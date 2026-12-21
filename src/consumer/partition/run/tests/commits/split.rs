//! A run of one key splits on a partition that sends transactionally.
//!
//! A call that does not fit in one transaction with the earlier calls of its
//! run fails, also when its handler ignores the refusal. The earlier calls
//! then settle first, and the call runs alone in its own transaction. A call
//! over a limit of one call fails before its decision. A call with no sends
//! reserves nothing. A rejected stage splits a run too.

use std::collections::HashSet;
use std::iter::{once, repeat};
use std::sync::Arc;

use color_eyre::eyre::{Result, ensure};
use parking_lot::Mutex;
use quickcheck::{Arbitrary, Gen, QuickCheck};
use serde_json::{Value, json};
use tokio::time::timeout;
use uuid::Uuid;

use super::super::leaf::{Script, Step};
use super::super::{drain, events, registry, tracker};
use super::full::outputs;
use super::selected::{self, Decisions, WINDOW, check_log, row};
use super::{Commit, GUARD, KEY, Plan, Publisher, SENDS, Tally, filter, identity};
use crate::Topic;
use crate::batch::{CallLimitError, Record};
use crate::consumer::event_context::EventContext;
use crate::consumer::middleware::deduplication::MemoryDeduplicationStore;
use crate::consumer::middleware::tests::test_support::faults::retry;
use crate::consumer::middleware::tests::test_support::paused;
use crate::consumer::partition::Stop;
use crate::consumer::partition::dispatch::Services;
use crate::consumer::partition::keyed::Runs;
use crate::decision::limits::{Limits, TRANSACTION};
use crate::loader::MemoryLoader;
use crate::state::manager::transactional_test_manager;
use crate::state::memory::{MemoryCellStore, MemoryCells};
use crate::tests::transactional::broker::{Owner, client, coordinator};
use crate::tests::transactional::probes::Watched;
use crate::timers::test_support::setup_timer_manager;

/// The tag of each record of a call after its first record.
const EXTRA: u8 = u8::MAX;

/// The shapes that the generator picks from. The common shapes repeat.
const SHAPES: [Shape; 9] = [
    Shape::Small,
    Shape::Small,
    Shape::Small,
    Shape::Zero,
    Shape::Zero,
    Shape::Large(Excess::Records),
    Shape::Large(Excess::Bytes),
    Shape::Over(Excess::Records),
    Shape::Over(Excess::Bytes),
];

/// The limit that a large call or a call over the limit fills.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Excess {
    Records,
    Bytes,
}

/// The sends of the call of one event.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Shape {
    /// No send.
    Zero,
    /// One record.
    Small,
    /// A call that fits in one transaction alone, but not after one small
    /// record. Only its records or only its bytes exceed the transaction.
    Large(Excess),
    /// A call one unit over the limit of one call in its first attempt. Each
    /// later attempt sends one record.
    Over(Excess),
}

/// A run of one message for each shape.
#[derive(Clone, Debug)]
struct Case {
    shapes: Vec<Shape>,
    /// Whether the store rejects the first stage. Only a first run whose
    /// calls all fit can reject.
    rejects: bool,
}

/// What the dispatch of a [`Case`] must do.
#[derive(Debug, Default)]
struct Expected {
    /// The calls of each event.
    calls: Vec<usize>,
    /// The event and the error of each refused call, in call order.
    refused: Vec<(usize, String)>,
    /// The records of each decision, in order.
    decisions: Vec<usize>,
    /// The transactions that a rejected stage aborts.
    aborts: usize,
}

impl Shape {
    /// The count of the records of the call in `attempt` after its first
    /// record, and the padding of the key of each.
    fn extras(self, attempt: usize) -> (usize, usize) {
        let small = small();
        match self {
            Self::Zero | Self::Small => (0, 0),
            Self::Over(_) if attempt > 1 => (0, 0),
            Self::Large(Excess::Records) => (TRANSACTION.records - 1, 0),
            Self::Over(Excess::Records) => (TRANSACTION.records, 0),
            // The call is half of a small record below the limit.
            Self::Large(Excess::Bytes) => (1, TRANSACTION.bytes - small * 5 / 2),
            Self::Over(Excess::Bytes) => (1, TRANSACTION.bytes + 1 - 2 * small),
        }
    }

    /// The bytes of each record of the call in `attempt`, in send order.
    fn records(self, attempt: usize) -> impl Iterator<Item = usize> {
        let small = small();
        let (count, padding) = self.extras(attempt);
        let first = once(small).filter(move |_| self != Self::Zero);
        first.chain(repeat(small + padding).take(count))
    }

    /// Adds the call in `attempt` to `open`, the records and bytes of the
    /// earlier calls of its run. The held work checks each record against
    /// the limit of the call, and then with `open` against the limit of one
    /// transaction.
    ///
    /// # Errors
    ///
    /// The first limit that a record of the call breaks.
    fn admit(self, open: &mut (usize, usize), attempt: usize) -> Result<(), CallLimitError> {
        let mut call = (0, 0);
        for bytes in self.records(attempt) {
            call = (call.0 + 1, call.1 + bytes);
            if call.0 > TRANSACTION.records {
                return Err(CallLimitError::Records {
                    required: call.0,
                    available: TRANSACTION.records,
                });
            }
            if call.1 > TRANSACTION.bytes {
                return Err(CallLimitError::Bytes {
                    required: call.1,
                    available: TRANSACTION.bytes,
                });
            }
            if open.0 + call.0 > TRANSACTION.records || open.1 + call.1 > TRANSACTION.bytes {
                return Err(CallLimitError::Run);
            }
        }
        *open = (open.0 + call.0, open.1 + call.1);
        Ok(())
    }

    /// Sends the records of the call of the event at `index` in `attempt`.
    /// The first record has the tag `index`, and each later record the tag
    /// [`EXTRA`]. A refused send ends the sends, and the call goes on, as a
    /// handler that ignores the error does. `refused` gets the refusal.
    pub(super) fn send<C>(
        self,
        context: &C,
        index: usize,
        attempt: usize,
        refused: &Mutex<Vec<(usize, String)>>,
    ) where
        C: EventContext<Payload = Value>,
    {
        let (count, padding) = self.extras(attempt);
        let padded = format!("{KEY}{}", "0".repeat(padding));
        let first = (self != Self::Zero).then_some((KEY, index));
        let extras = repeat((padded.as_str(), usize::from(EXTRA))).take(count);
        for (key, tag) in first.into_iter().chain(extras) {
            if let Err(error) = context.send(Topic::from(SENDS), key, json!({ "tag": tag })) {
                refused.lock().push((index, error.to_string()));
                return;
            }
        }
    }
}

impl Arbitrary for Case {
    fn arbitrary(g: &mut Gen) -> Self {
        let length = usize::from(u8::arbitrary(g) % 4 + 2);
        let shapes: Vec<Shape> = (0..length)
            .map(|_| *g.choose(&SHAPES).unwrap_or(&Shape::Small))
            .collect();
        let fits = Expected::new(length).run(&shapes, 0).1.is_none();
        Self {
            rejects: fits && bool::arbitrary(g),
            shapes,
        }
    }
}

impl Expected {
    fn new(length: usize) -> Self {
        Self {
            calls: vec![0; length],
            ..Self::default()
        }
    }

    /// The rule of runs for `case`. When call k of a run fails, calls 1 to
    /// k − 1 settle in one transaction, message k runs alone, and the rest
    /// forms a new run. A failed call 1 and a rejected stage split the run:
    /// each message then runs alone. A run of one message runs alone.
    fn of(case: &Case) -> Self {
        let shapes = &case.shapes;
        let mut expected = Self::new(shapes.len());
        let mut start = 0;
        while start < shapes.len() {
            if shapes.len() - start == 1 {
                expected.alone(shapes, start);
                break;
            }
            let (records, failed) = expected.run(shapes, start);
            start = match failed {
                Some(at) if at > start => {
                    expected.decide(records);
                    expected.alone(shapes, at);
                    at + 1
                }
                None if !(case.rejects && start == 0) => {
                    expected.decide(records);
                    shapes.len()
                }
                _ => {
                    expected.aborts = usize::from(failed.is_none() && records > 0);
                    for at in start..shapes.len() {
                        expected.alone(shapes, at);
                    }
                    shapes.len()
                }
            };
        }
        expected
    }

    /// Calls the events of a run from `start` until a call fails. Returns
    /// the records that the calls before it hold, and the failed call.
    fn run(&mut self, shapes: &[Shape], start: usize) -> (usize, Option<usize>) {
        let mut open = (0, 0);
        for (at, shape) in shapes.iter().enumerate().skip(start) {
            self.calls[at] += 1;
            if let Err(error) = shape.admit(&mut open, self.calls[at]) {
                self.refused.push((at, error.to_string()));
                return (open.0, Some(at));
            }
        }
        (open.0, None)
    }

    /// Calls the event at `at` alone until its call fits.
    fn alone(&mut self, shapes: &[Shape], at: usize) {
        loop {
            self.calls[at] += 1;
            let mut open = (0, 0);
            match shapes[at].admit(&mut open, self.calls[at]) {
                Ok(()) => {
                    self.decide(open.0);
                    return;
                }
                Err(error) => self.refused.push((at, error.to_string())),
            }
        }
    }

    /// A transaction of `records` records saves one decision. Calls with no
    /// sends begin no transaction.
    fn decide(&mut self, records: usize) {
        if records > 0 {
            self.decisions.push(records);
        }
    }
}

/// A run of one message for each shape follows the rule of runs, on a
/// partition that sends transactionally with the default limits.
///
/// - No call overtakes an earlier one: the broker shows the records of each
///   call together, in event order.
/// - The refused calls and their errors equal the model. A large call fails
///   after one small record, by its records alone or by its bytes alone. A call
///   over the limit of one call fails at that limit when no earlier record of
///   its run is open. A refused call fails although its handler returns `Ok`.
/// - Each event has the calls of the model, and its first record has one
///   visible copy, unless its last call sends nothing.
/// - Each decision holds the records of the model: the earlier calls first,
///   then the large call alone. A refused call has no decision. Each Kafka
///   commit has its decision, and each Kafka transaction holds a record.
/// - The client reserves once for each decision and for each aborted
///   transaction, so a call with no sends reserves nothing.
/// - A rejected stage of a run that holds a send aborts one transaction.
/// - Every later record of a call is visible once, and every offset commits.
#[test]
fn prop_a_run_splits_at_the_limits_of_one_transaction() {
    QuickCheck::new().quickcheck((|case| paused(split_run(case))) as fn(Case) -> Result<()>);
}

/// One fixed case of the property: a run of two messages whose stage the
/// store rejects once. The split awaits the abort of the open transaction of
/// the run. Each message then processes alone and publishes its record once.
#[test]
fn a_split_run_awaits_the_abort_of_its_transaction() -> Result<()> {
    paused(split_run(Case {
        shapes: vec![Shape::Small; 2],
        rejects: true,
    }))
}

async fn split_run(case: Case) -> Result<()> {
    let length = case.shapes.len();
    let cells = selected::cells(&MemoryCellStore::new(MemoryCells::new()), case.rejects)?;
    let dedup = MemoryDeduplicationStore::new();
    let segment = Uuid::new_v4();
    let script = Arc::new(Script::one_key(&vec![Step::Count; length], length));
    let tracker = tracker(length);
    let ([queue, ..], ids) = events(&script, &tracker).await?;
    let ids: Arc<[Uuid]> = Arc::from(ids);

    // No call commits, so every record publishes at the end of an attempt.
    let tally = Tally::default();
    let publisher = Publisher {
        plan: Plan {
            at: length,
            commit: Commit::Whole,
            heals: 1,
            crash: false,
            overflows: false,
        },
        writes: true,
        ids: ids.clone(),
        shapes: Arc::from(case.shapes.as_slice()),
        dedup: dedup.clone(),
        tally: tally.clone(),
    };
    let decisions = Decisions::new(&cells, tally.decisions.clone()).await?;
    let transactions = client(&tally.broker, Limits::DEFAULT)?;
    let coordinator = coordinator(
        transactions.clone(),
        Owner::default(),
        decisions,
        row(),
        WINDOW,
        Limits::DEFAULT,
    );
    let coordinator = Watched::new(coordinator.await?);
    let seen = coordinator.seen();
    let loader = MemoryLoader::<Value>::new();
    let manager = transactional_test_manager(
        cells,
        dedup.clone(),
        registry()?,
        segment,
        (),
        loader,
        coordinator,
    );

    let (_stream, timers, shutdown) = setup_timer_manager().await?;
    let shutdown_rx = shutdown.subscribe();
    let services = Services {
        shutdown_rx: &shutdown_rx,
        timer_manager: &timers,
        state_manager: &manager,
        stop: &Stop::new("test-topic".into(), 0),
    };
    let handler = retry(filter(publisher, dedup.clone()))?;
    timeout(GUARD, drain(queue, Runs::new(length), &handler, services)).await?;

    let (aborts, reserved) = (seen.aborts(), transactions.reservations());
    check(&case, &tally, aborts, reserved, &ids)?;
    let last = i64::try_from(length)? - 1;
    ensure!(
        tracker.shutdown().await == Some(last),
        "an offset never committed"
    );
    Ok(())
}

/// Checks what the dispatch of `case` left against [`Expected::of`]: the
/// records, the calls, the refusals and the decisions in `tally`, and the
/// `aborts` and the `reserved` reservations of the partition. `ids` are the
/// dedup ids of the events.
fn check(case: &Case, tally: &Tally, aborts: usize, reserved: usize, ids: &[Uuid]) -> Result<()> {
    let expected = Expected::of(case);
    check_order(tally)?;
    ensure!(
        aborts == expected.aborts,
        "the split awaited {aborts} aborts, expected {}",
        expected.aborts
    );
    // The records of the last call of each event, which settles it.
    let settled = |index: usize| case.shapes[index].records(expected.calls[index]);
    let length = case.shapes.len();
    tally.check(
        length,
        |index| (expected.calls[index], settled(index).count().min(1)),
        |index| ids[index],
    )?;
    let refused = tally.refused.lock().clone();
    ensure!(
        refused == expected.refused,
        "the calls were refused {refused:?}, expected {:?}",
        expected.refused
    );

    let decided: Vec<usize> = (tally.decisions.lock().iter())
        .map(|logged| outputs(&logged.decision))
        .collect();
    ensure!(
        decided == expected.decisions,
        "the decisions held {decided:?} records, expected {:?}",
        expected.decisions
    );
    check_log(&tally.decisions, &tally.broker)?;
    ensure!(
        reserved == decided.len() + aborts,
        "the runs made {reserved} reservations for {} decisions and {aborts} aborts",
        decided.len()
    );

    let extras: usize = (0..length)
        .map(|index| settled(index).count().saturating_sub(1))
        .sum();
    let published = tally.published();
    let later: Vec<&str> = (published.iter())
        .filter(|(tag, _)| *tag == EXTRA)
        .map(|(_, id)| id.as_str())
        .collect();
    let distinct = later.iter().collect::<HashSet<_>>().len();
    ensure!(
        later.len() == extras && distinct == extras,
        "the broker holds {} later records, {distinct} distinct, expected {extras} once",
        later.len()
    );
    Ok(())
}

/// Checks that the broker shows the records of each call together, in event
/// order. A record with the tag [`EXTRA`] belongs to the call of the record
/// before it.
fn check_order(tally: &Tally) -> Result<()> {
    let published = tally.published();
    ensure!(
        published.first().is_none_or(|(tag, _)| *tag != EXTRA),
        "the broker shows a later record of a call before its first record"
    );
    let mut tags: Vec<u8> = (published.iter())
        .scan(0, |owner, (tag, _)| {
            if *tag != EXTRA {
                *owner = *tag;
            }
            Some(*owner)
        })
        .collect();
    tags.dedup();
    ensure!(
        tags.is_sorted(),
        "a later call overtook an earlier one: the broker published the tags {tags:?}"
    );
    Ok(())
}

/// The bytes of a record with the key [`KEY`], as the held work counts them.
/// The model producer has an empty source system, and its payload is the
/// one-byte tag.
fn small() -> usize {
    let id = identity(Uuid::nil(), 0);
    Record::new(Topic::from(SENDS), KEY, Some(Box::new([0_u8])), id).bytes("")
}
