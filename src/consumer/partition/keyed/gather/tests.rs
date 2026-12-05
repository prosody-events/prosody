//! Properties of run formation.
//!
//! A run is a prefix of its key's queue. Every member has the head's exact
//! key, only the last member can request a result, and the run holds at most
//! `limit` messages. Every entry that does not join a run keeps its place.

use std::collections::VecDeque;
use std::future::ready;
use std::sync::Arc;
use std::time::Duration;

use color_eyre::eyre::{Result, ensure};
use futures::StreamExt;
use futures::stream::{iter, once};
use parking_lot::Mutex;
use quickcheck::{Arbitrary, Gen, QuickCheck};
use tokio::sync::watch;
use tokio::time::timeout;

use super::{Gather, Member, Rest, Runs, Singles, Unit};
use crate::consumer::Keyed;
use crate::consumer::partition::ShutdownPhase;
use crate::consumer::partition::keyed::{Arrival, KeyManager};
use crate::heartbeat::Heartbeat;
use crate::test_util::TEST_RUNTIME;

/// The count of keys in a queue.
const KEYS: u8 = 3;

/// A queue entry: a message that can join a run, or an excise or a timer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Entry {
    Message(Message),
    Other { key: u8, id: u16 },
}

/// A message with its key, a unique id, and its result request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Message {
    key: u8,
    id: u16,
    request: bool,
}

/// A run limit from 2 to 8.
#[derive(Clone, Copy, Debug)]
struct Limit(usize);

/// Entries of [`KEYS`] keys, with unique ids. A key mostly repeats, so a key
/// often has a backlog.
#[derive(Clone, Debug)]
struct Entries(Vec<Entry>);

impl Keyed for Entry {
    type Key = u8;

    fn key(&self) -> &u8 {
        match self {
            Self::Message(message) => &message.key,
            Self::Other { key, .. } => key,
        }
    }
}

impl Keyed for Message {
    type Key = u8;

    fn key(&self) -> &u8 {
        &self.key
    }
}

impl From<Message> for Entry {
    fn from(message: Message) -> Self {
        Self::Message(message)
    }
}

impl Member for Entry {
    type Message = Message;

    fn into_message(self) -> Result<Message, Self> {
        match self {
            Self::Message(message) => Ok(message),
            other @ Self::Other { .. } => Err(other),
        }
    }

    fn requests_result(message: &Message) -> bool {
        message.request
    }
}

impl Arbitrary for Limit {
    fn arbitrary(g: &mut Gen) -> Self {
        Self(usize::arbitrary(g) % 7 + 2)
    }

    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        Box::new((2..self.0).rev().map(Self))
    }
}

impl Arbitrary for Entries {
    fn arbitrary(g: &mut Gen) -> Self {
        let len = usize::arbitrary(g) % 24;
        let mut key = u8::arbitrary(g) % KEYS;
        let next = |id| {
            if u8::arbitrary(g) % 4 == 0 {
                key = u8::arbitrary(g) % KEYS;
            }
            entry(g, key, id)
        };
        Self((0_u16..).take(len).map(next).collect())
    }

    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        let entries = self.0.clone();
        Box::new((0..entries.len()).rev().map(move |skip| {
            let mut fewer = entries.clone();
            fewer.remove(skip);
            Self(fewer)
        }))
    }
}

/// The run rules hold for every queue and limit, with two keys in one queue as
/// after a hash collision. The first entry is the head. `Singles` takes only
/// the head. A cut at any count splits a run in order, and its rest is a run
/// only when it holds two or more messages.
#[test]
fn prop_gather_takes_a_valid_prefix() {
    fn property(entries: Entries, limit: Limit, cut: usize) -> Result<bool> {
        let mut original: VecDeque<Entry> = entries.0.into_iter().collect();
        let Some(head) = original.pop_front() else {
            return Ok(true);
        };

        let mut queue = original.clone();
        ensure!(Singles.gather(head, &mut queue) == head && queue == original);

        let mut queue = original.clone();
        let members: Vec<Entry> = match (Runs { limit: limit.0 }).gather(head, &mut queue) {
            Unit::One(entry) => vec![entry],
            Unit::Run(run) => {
                let all = run.messages().to_vec();
                ensure!(all.len() >= 2, "a run of one message");
                let count = cut % (all.len() + 1);
                let (done, rest) = run.cut(count);
                let rest = match rest {
                    None => Vec::new(),
                    Some(Rest::One(message)) => vec![message],
                    Some(Rest::Run(rest)) => {
                        ensure!(rest.messages().len() >= 2, "a cut left a run of one");
                        rest.into_messages()
                    }
                };
                ensure!(
                    done == all[..count] && rest == all[count..],
                    "a cut at {count} reordered the run"
                );
                all.into_iter().map(Entry::from).collect()
            }
        };
        ensure!(members[0] == head, "the unit does not start at the head");
        let taken = members.len() - 1;
        ensure!(
            members[1..].iter().eq(original.iter().take(taken)),
            "the members are not a prefix of the queue"
        );
        ensure!(
            queue.iter().eq(original.iter().skip(taken)),
            "the rest of the queue moved"
        );
        ensure!(members.len() <= limit.0, "the run is longer than its limit");
        ensure!(
            taken == 0 || members.iter().all(|m| matches!(m, Entry::Message(_))),
            "an excise or a timer joined a run"
        );
        ensure!(
            members.iter().all(|m| m.key() == head.key()),
            "a run mixes keys"
        );
        // Only a message that requests no result can have a member after it.
        let open = |entry: &Entry| matches!(entry, Entry::Message(Message { request: false, .. }));
        let last = members[taken];
        ensure!(
            members[..taken].iter().all(open),
            "a member before the last requests a result"
        );
        let blocked = queue.front().is_none_or(|front| match front {
            Entry::Message(next) => next.key() != last.key(),
            Entry::Other { .. } => true,
        });
        ensure!(
            members.len() == limit.0 || !open(&last) || blocked,
            "the unit stopped before a message that could join it"
        );
        Ok(true)
    }
    QuickCheck::new().quickcheck(property as fn(Entries, Limit, usize) -> Result<bool>);
}

/// A key manager under `Runs` dispatches each key's entries in arrival order,
/// and one unit at a time for each key. A unit of two or more messages starts
/// only from the queue. Every handler waits until the stream gave all its
/// entries, so every later entry of a key waits in its queue, and the units
/// equal the model of a queue drain.
#[test]
fn prop_key_manager_forms_runs() {
    fn property(entries: Entries, limit: Limit) -> Result<bool> {
        TEST_RUNTIME.block_on(drive(entries.0, limit.0))?;
        Ok(true)
    }
    QuickCheck::new().quickcheck(property as fn(Entries, Limit) -> Result<bool>);
}

async fn drive(entries: Vec<Entry>, limit: usize) -> Result<()> {
    let total = entries.len();
    let (open_tx, open_rx) = watch::channel(false);
    let (done_tx, done_rx) = watch::channel(0_usize);
    let (_shutdown_tx, shutdown_rx) = watch::channel(ShutdownPhase::default());
    let units = Arc::new(Mutex::new(Vec::with_capacity(total)));
    // The manager stops when its stream ends, so the stream ends only after
    // every entry ran. A failed wait ends the stream early, or leaves the
    // count short until the hang guard fails the test.
    let end = once(async move {
        open_tx.send_replace(true);
        let mut done_rx = done_rx;
        done_rx.wait_for(|done| *done == total).await.map(drop)
    })
    .filter_map(|_| ready(None::<Entry>));

    let manager = KeyManager::new(Runs { limit }, |unit: Unit<Entry>, arrival| {
        let units = units.clone();
        let (mut open, done) = (open_rx.clone(), done_tx.clone());
        async move {
            let members: Vec<Entry> = match unit {
                Unit::One(entry) => vec![entry],
                Unit::Run(run) => run.into_messages().into_iter().map(Entry::from).collect(),
            };
            let count = members.len();
            units.lock().push((members, arrival));
            open.wait_for(|open| *open).await?;
            done.send_modify(|done| *done += count);
            Ok::<_, watch::error::RecvError>(())
        }
    });
    let processed = manager.process_messages(
        iter(entries.clone()).chain(end),
        Heartbeat::new("test", Duration::from_secs(30)),
        shutdown_rx,
    );
    timeout(Duration::from_secs(60), processed).await?;

    let units = units.lock();
    for key in 0..KEYS {
        let mine: Vec<Entry> = entries
            .iter()
            .copied()
            .filter(|e| *e.key() == key)
            .collect();
        let actual: Vec<&(Vec<Entry>, Arrival)> = units
            .iter()
            .filter(|(members, _)| *members[0].key() == key)
            .collect();
        let mut expected = Vec::with_capacity(mine.len());
        if let Some((&first, rest)) = mine.split_first() {
            expected.push((vec![first], Arrival::Free));
            let mut queue: VecDeque<Entry> = rest.iter().copied().collect();
            while let Some(head) = queue.pop_front() {
                expected.push((model(head, &mut queue, limit), Arrival::Queued));
            }
        }
        ensure!(
            actual
                .iter()
                .map(|unit| (&unit.0, unit.1))
                .eq(expected.iter().map(|u| (&u.0, u.1))),
            "key {key}: units {actual:?}, expected {expected:?}"
        );
    }
    Ok(())
}

/// The members of the unit at `head`, by the run rules alone.
fn model(head: Entry, queue: &mut VecDeque<Entry>, limit: usize) -> Vec<Entry> {
    let mut members = vec![head];
    loop {
        let open = matches!(
            members[members.len() - 1],
            Entry::Message(Message { request: false, .. })
        );
        match queue.front() {
            Some(&Entry::Message(next)) if open && members.len() < limit => {
                queue.pop_front();
                members.push(Entry::Message(next));
            }
            _ => return members,
        }
    }
}

/// An entry of `key`: mostly messages, some with a request.
fn entry(g: &mut Gen, key: u8, id: u16) -> Entry {
    match u8::arbitrary(g) % 8 {
        0 => Entry::Other { key, id },
        1 | 2 => Entry::Message(Message {
            key,
            id,
            request: true,
        }),
        _ => Entry::Message(Message {
            key,
            id,
            request: false,
        }),
    }
}
