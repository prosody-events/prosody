//! The identities of the records that a run of events sends, from the
//! handler to a consumer.
//!
//! A run of source messages sends records with event ids, records without
//! one, and excises to a few output keys. One call can also send to many
//! keys, so it counts its sends in an index. One call can commit between its
//! sends. A later call of the run can fail after its sends. The leaf discards
//! it, and the run ends before it. A failure replays a suffix of the run, one
//! message for each attempt. A replay can send other records than the first
//! attempt: it can resume after a checkpoint, reorder its sends, or change
//! its payloads. The broker confirms a prefix of the records of each failed
//! attempt. A consumer then reads the topic and skips each record whose dedup
//! id it already saw.

mod broker;

use super::{Context, commit, paused};
use crate::Key;
use crate::batch::{abort_run, attempt, discard_call, end_run, run_call};
use crate::consumer::event_context::EventContext;
use crate::consumer::message::{ConsumerMessage, ConsumerMessageValue, ConsumerRecord};
use crate::consumer::middleware::deduplication::{DedupIdentity, dedup_uuid_for_record};
use crate::consumer::middleware::next_call;
use crate::consumer::middleware::run::RunIds;
use crate::consumer::middleware::tests::test_support::MockEventContext;
use crate::record::RecordId;
use crate::state::descriptor::Registered;
use crate::state::marker::LaterIds;
use crate::state::session::LifecycleAccess;
use crate::state::session::sealed::{MessageMarker, StateLifecycle};
use crate::state::tests::support::UnavailableState;
use broker::Broker;
use color_eyre::eyre::{Report, Result, ensure};
use quickcheck::{Arbitrary, Gen, QuickCheck, TestResult};
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Semaphore;
use tracing::Span;
use uuid::Uuid;

/// The output topic of every record.
const TOPIC: &str = "out";

/// The count of output keys.
const KEYS: u8 = 3;

/// The count of distinct keys of a wide call. A call with more than 64 keys
/// counts its sends in an index.
const WIDE: usize = 70;

/// The dedup coordinates of the consumer of the output topic.
const READER: DedupIdentity<'static> = DedupIdentity {
    version: "1",
    group_id: "reader",
    topic: TOPIC,
    partition: 0,
};

/// What one send of a handler holds.
#[derive(Clone, Copy, Debug)]
enum Kind {
    /// A payload with an event id.
    Event,
    /// A payload without an event id.
    Plain,
    /// An excise, which has no payload.
    Excise,
}

/// How a replay attempt changes the sends of its message.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Change {
    /// The same sends.
    Same,
    /// The sends from this one on, as after a checkpoint.
    Resume(u8),
    /// The sends in reverse order.
    Reverse,
    /// The same sends, with a new payload for each send without an event id.
    Rewrite,
}

/// A run, and the failures that replay a suffix of it.
#[derive(Clone, Debug)]
struct Case {
    /// The sends of each message of the run, in offset order: the output key
    /// and the kind.
    messages: Vec<Vec<(u8, Kind)>>,
    /// The message that also sends one record to each of [`WIDE`] other keys,
    /// before its send at this position or at its end.
    wide: Option<(usize, u8)>,
    /// The call of the run that commits, and the count of its sends before
    /// the commit. The commit completes the messages before it, so they do
    /// not replay.
    commit: Option<(usize, u8)>,
    /// The later call of the run that fails after its sends and its commit.
    /// When the leaf discards it, the end of the run completes the messages
    /// before it.
    fails: Option<usize>,
    /// The records that the broker confirms in the run. `None` confirms each
    /// record, and the run still replays, as after a failed source commit.
    confirms: Option<u8>,
    /// The records that the broker confirms in each failed attempt of a
    /// replayed message, and the change of the attempt, by message.
    retries: Vec<Vec<(u8, Change)>>,
    /// The change of the attempt that completes each replayed message.
    finals: Vec<Change>,
}

impl Arbitrary for Kind {
    fn arbitrary(g: &mut Gen) -> Self {
        *g.choose(&[Self::Event, Self::Event, Self::Plain, Self::Excise])
            .unwrap_or(&Self::Event)
    }
}

impl Arbitrary for Change {
    /// Half of the attempts make the same sends.
    fn arbitrary(g: &mut Gen) -> Self {
        match u8::arbitrary(g) % 6 {
            0..=2 => Self::Same,
            3 => Self::Resume(u8::arbitrary(g) % 4),
            4 => Self::Reverse,
            _ => Self::Rewrite,
        }
    }

    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        Box::new((*self != Self::Same).then_some(Self::Same).into_iter())
    }
}

impl Arbitrary for Case {
    fn arbitrary(g: &mut Gen) -> Self {
        // In half of the cases every replay makes the same sends, so the
        // checks of each applied record run.
        let same = bool::arbitrary(g);
        let change = |g: &mut Gen| {
            if same {
                Change::Same
            } else {
                Change::arbitrary(g)
            }
        };
        let messages = 1 + usize::arbitrary(g) % 4;
        let send = |g: &mut Gen| (u8::arbitrary(g) % KEYS, Kind::arbitrary(g));
        let sends = |g: &mut Gen| (0..usize::arbitrary(g) % 5).map(|_| send(g)).collect();
        let budget = |g: &mut Gen| u8::arbitrary(g) % 8;
        let retry = |g: &mut Gen| (budget(g), change(g));
        let retries = |g: &mut Gen| (0..usize::arbitrary(g) % 3).map(|_| retry(g)).collect();
        Self {
            messages: (0..messages).map(|_| sends(g)).collect(),
            wide: bool::arbitrary(g)
                .then(|| (usize::arbitrary(g) % messages, u8::arbitrary(g) % 5)),
            commit: bool::arbitrary(g)
                .then(|| (usize::arbitrary(g) % messages, u8::arbitrary(g) % 5)),
            fails: (messages > 1 && bool::arbitrary(g))
                .then(|| 1 + usize::arbitrary(g) % (messages - 1)),
            confirms: bool::arbitrary(g).then(|| budget(g)),
            retries: (0..messages).map(|_| retries(g)).collect(),
            finals: (0..messages).map(|_| change(g)).collect(),
        }
    }

    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        let parts = (
            self.messages.clone(),
            self.confirms,
            self.retries.clone(),
            self.finals.clone(),
        );
        let (wide, commit, fails) = (self.wide, self.commit, self.fails);
        Box::new(
            parts
                .shrink()
                // A shrunk case keeps one retry list and one final change per
                // message, and a commit and a failure within the messages.
                .filter(move |(messages, _, retries, finals)| {
                    let calls = messages.len();
                    calls > 0
                        && retries.len() == calls
                        && finals.len() == calls
                        && wide.is_none_or(|(at, _)| at < calls)
                        && commit.is_none_or(|(at, _)| at < calls)
                        && fails.is_none_or(|at| at < calls)
                })
                .map(move |(messages, confirms, retries, finals)| Self {
                    messages,
                    wide,
                    commit,
                    fails,
                    confirms,
                    retries,
                    finals,
                }),
        )
    }
}

/// A consumer that skips the duplicates of a replay loses no record. When
/// each replay makes the same sends, it also applies each record once.
///
/// The checks:
/// - The consumer skips a record only when it applied an identical record of
///   the same key before.
/// - When each replay makes the same sends, the last record of each key on the
///   topic is the last record that the handlers sent for it.
/// - When each replay makes the same sends, the records of each key that a
///   consumer applies are the records that the handlers sent for it, once each,
///   in send order.
#[test]
fn prop_replays_keep_the_last_record() {
    QuickCheck::new().quickcheck((|case| paused(replay(case))) as fn(Case) -> TestResult);
}

/// Runs `case`, replays its suffix, and checks the topic.
async fn replay(case: Case) -> Result<()> {
    let ids: Vec<_> = (1..=case.messages.len() as u128)
        .map(Uuid::from_u128)
        .collect();
    let payloads = payloads(&case.messages, case.wide);
    let broker = Broker::default();

    broker.confirm(case.confirms);
    let completed = run(&case, &ids, &payloads, &broker).await?;
    for index in completed..case.messages.len() {
        let mut state = UnavailableState::new().with_marker(MessageMarker::new(ids[index]));
        let retries = case.retries[index]
            .iter()
            .map(|&(budget, change)| (Some(budget), change));
        let attempts = retries.chain([(None, case.finals[index])]).enumerate();
        for (tries, (budget, change)) in attempts {
            broker.confirm(budget);
            let context: Context = MockEventContext::new().with_session(state.clone());
            let sent = &vary(&payloads[index], change, tries);
            let result = attempt(
                &(),
                &broker,
                Duration::ZERO,
                false,
                context,
                |holding| async move { send_all(&holding, sent) },
            )
            .await;
            if result.is_ok() {
                break;
            }
            state = state.next_attempt().await;
        }
    }
    let same = case.retries.iter().flatten().map(|&(_, change)| change);
    let same = same
        .chain(case.finals.iter().copied())
        .all(|change| change == Change::Same);
    check(&broker.log(), &payloads, same)
}

/// Runs the messages of `case` as one run, and returns the count of messages
/// that a commit or the end of the run completed.
async fn run(
    case: &Case,
    ids: &[Uuid],
    payloads: &[Vec<(Key, Option<Value>)>],
    broker: &Broker,
) -> Result<usize> {
    let context: Context = MockEventContext::new().with_session(UnavailableState::new());
    let session = context.state(Registered::new(LifecycleAccess))?;
    session
        .attempt_view()
        .run_view()
        .open_run(&RunIds::of(ids[0], &ids[1..]));

    let mut completed = 0;
    for (index, sent) in payloads.iter().enumerate() {
        if index > 0 {
            next_call(&context).await;
        }
        let commits = (case.commit)
            .filter(|&(at, _)| at == index)
            .map(|(_, before)| usize::from(before).min(sent.len()));
        let fails = case.fails == Some(index);
        let called = run_call(&(), broker, context.clone(), None, |holding| async move {
            let (before, after) = sent.split_at(commits.unwrap_or(sent.len()));
            send_all(&holding, before)?;
            if commits.is_some() {
                commit(&holding).await?;
            }
            send_all(&holding, after)?;
            ensure!(!fails, "call {index} failed");
            Ok::<_, Report>(())
        })
        .await;
        if called.is_err() {
            if index > 0 && discard_call(&context).await.is_some() {
                let list = LaterIds::default();
                let end = end_run::<_, _, _, _, Report>(
                    &(),
                    broker,
                    Duration::ZERO,
                    false,
                    context,
                    list,
                    (),
                );
                return Ok(if end.await.is_ok() { index } else { completed });
            }
            abort_run(&(), &context).await;
            return Ok(completed);
        }
        if commits.is_some() {
            completed = index;
        }
    }
    let list = LaterIds::default();
    let ended =
        end_run::<_, _, _, _, Report>(&(), broker, Duration::ZERO, false, context, list, ());
    drop(ended.await);
    Ok(completed)
}

/// The record of each send, by message: its key, and its payload or `None`
/// for an excise. Each payload has a distinct tag, and a payload with an
/// event id has a distinct id. The `wide` message also sends a record without
/// an event id to each of [`WIDE`] other keys.
fn payloads(
    messages: &[Vec<(u8, Kind)>],
    wide: Option<(usize, u8)>,
) -> Vec<Vec<(Key, Option<Value>)>> {
    let mut tag = 0_u32;
    let mut record = |key: String, kind: Kind| {
        tag += 1;
        let payload = match kind {
            Kind::Event => Some(json!({ "tag": tag, "id": format!("event-{tag}") })),
            Kind::Plain => Some(json!({ "tag": tag })),
            Kind::Excise => None,
        };
        (Key::from(key), payload)
    };
    let mut records = Vec::with_capacity(messages.len());
    for (index, sends) in messages.iter().enumerate() {
        let mut sent: Vec<_> = (sends.iter())
            .map(|&(key, kind)| record(key.to_string(), kind))
            .collect();
        if let Some((_, at)) = wide.filter(|&(message, _)| message == index) {
            let at = usize::from(at).min(sent.len());
            let after = sent.split_off(at);
            sent.extend((0..WIDE).map(|key| record(format!("wide-{key}"), Kind::Plain)));
            sent.extend(after);
        }
        records.push(sent);
    }
    records
}

/// The sends of replay `attempt` of a message that first sent `sent`.
fn vary(
    sent: &[(Key, Option<Value>)],
    change: Change,
    attempt: usize,
) -> Vec<(Key, Option<Value>)> {
    match change {
        Change::Same => sent.to_vec(),
        Change::Resume(from) => sent[usize::from(from).min(sent.len())..].to_vec(),
        Change::Reverse => sent.iter().rev().cloned().collect(),
        Change::Rewrite => sent
            .iter()
            .map(|(key, payload)| {
                let payload = payload.clone().map(|mut payload| {
                    if payload.get("id").is_none() {
                        payload["attempt"] = json!(attempt);
                    }
                    payload
                });
                (key.clone(), payload)
            })
            .collect(),
    }
}

/// Sends each record of `sent` through `context`.
fn send_all<C>(context: &C, sent: &[(Key, Option<Value>)]) -> Result<()>
where
    C: EventContext<Payload = Value>,
{
    for (key, payload) in sent {
        match payload {
            Some(payload) => context
                .send(TOPIC.into(), key, payload.clone())
                .map_err(|error| Report::msg(error.to_string()))?,
            None => context.excise(TOPIC.into(), key)?,
        }
    }
    Ok(())
}

/// Checks the topic `log` against the records that the handlers first sent.
/// The checks that need the same sends in each replay run only when `same`.
fn check(
    log: &[(Key, Option<Value>, RecordId)],
    payloads: &[Vec<(Key, Option<Value>)>],
    same: bool,
) -> Result<()> {
    let mut last = BTreeMap::new();
    let mut applied = BTreeMap::<&Key, Vec<&Option<Value>>>::new();
    let mut seen = HashSet::new();
    for (offset, (key, payload, id)) in log.iter().enumerate() {
        last.insert(key, payload);
        let earlier = applied.entry(key).or_default();
        if seen.insert(dedup_id(key, payload.as_ref(), id, offset)?) {
            earlier.push(payload);
        } else {
            ensure!(
                earlier.contains(&payload),
                "the consumer lost {payload:?} of key {key} at offset {offset}"
            );
        }
    }
    if !same {
        return Ok(());
    }

    let mut sent = BTreeMap::<&Key, Vec<&Option<Value>>>::new();
    for (key, payload) in payloads.iter().flatten() {
        sent.entry(key).or_default().push(payload);
    }

    let intended: BTreeMap<_, _> = sent
        .iter()
        .map(|(&key, sent)| (key, sent[sent.len() - 1]))
        .collect();
    ensure!(
        last == intended,
        "the topic ends on {last:?}, not {intended:?}"
    );
    ensure!(
        applied == sent,
        "the consumer applied {applied:?}, not {sent:?}"
    );
    Ok(())
}

/// The dedup id that a consumer derives for the record at `offset`.
fn dedup_id(key: &Key, payload: Option<&Value>, id: &RecordId, offset: usize) -> Result<Uuid> {
    let record = match payload {
        Some(payload) => ConsumerRecord::Message(message(key, id, offset, payload.clone())?),
        None => ConsumerRecord::Excise(message(key, id, offset, ())?),
    };
    Ok(dedup_uuid_for_record(READER, &record))
}

/// The consumer message of the record at `offset`.
fn message<P: Default>(
    key: &Key,
    id: &RecordId,
    offset: usize,
    payload: P,
) -> Result<ConsumerMessage<P>> {
    let value = ConsumerMessageValue {
        record_id: Some(id.clone()),
        offset: i64::try_from(offset)?,
        key: key.clone(),
        payload,
        ..ConsumerMessageValue::default()
    };
    let permit = Arc::new(Semaphore::new(1)).try_acquire_owned()?;
    Ok(ConsumerMessage::new(value, Span::none(), permit))
}
