//! Runs whose calls fit alone, but not in one transaction together, on a
//! partition that sends transactionally.

use std::collections::{HashSet, VecDeque};
use std::future::ready;
use std::sync::Arc;

use color_eyre::eyre::{Result, bail, ensure};
use parking_lot::Mutex;
use serde_json::{Value, json};
use uuid::Uuid;

use super::super::{Event, drain, registry, tracker};
use super::selected::{self, Decisions, WINDOW, row};
use super::{KEY, SENDS, Tally, terminal};
use crate::Topic;
use crate::batch::CallLimitError;
use crate::consumer::DemandType;
use crate::consumer::event_context::EventContext;
use crate::consumer::message::{ConsumerMessage, ConsumerMessageValue, UncommittedEvent};
use crate::consumer::middleware::FallibleHandler;
use crate::consumer::middleware::deduplication::{DeduplicationHandler, MemoryDeduplicationStore};
use crate::consumer::middleware::providers::LeafHandler;
use crate::consumer::middleware::tests::test_support::faults::retry;
use crate::consumer::middleware::tests::test_support::{
    TestError, create_answering_message, paused,
};
use crate::consumer::partition::Stop;
use crate::consumer::partition::dispatch::Services;
use crate::consumer::partition::keyed::Runs;
use crate::consumer::partition::offsets::OffsetTracker;
use crate::consumer::startup::FlushBudget;
use crate::decision::limits::{DECISION_BYTES, Limits, TRANSACTION};
use crate::decision::{Decision, Destination, Run, Source, Stage};
use crate::error::ErrorCategory;
use crate::loader::MemoryLoader;
use crate::state::manager::transactional_test_manager;
use crate::state::memory::{MemoryCellStore, MemoryCells};
use crate::tests::transactional::broker::{Owner, client, coordinator};
use crate::tests::transactional::probes::Watched;
use crate::timers::Trigger;
use crate::timers::test_support::setup_timer_manager;

/// The dedup version of the test coordinator. The decision of each run
/// holds it.
const VERSION: &str = "v1";

/// The records of each call of a full run: more than half of the call limit,
/// so two calls do not fit in one transaction.
const HALF: usize = TRANSACTION.records / 2 + 1;

/// A run of three messages whose calls each send [`HALF`] records. Each call
/// fits alone, but call 2 does not fit in the transaction of call 1. Its
/// handler ignores the refusal, and the call still fails. The fold discards
/// it, so call 1 settles in the first attempt. Message 2 then runs alone, and
/// message 3 starts a new run. No prepare fails and no transaction aborts.
/// Each record publishes once.
#[test]
fn a_full_transaction_settles_the_earlier_calls_first() -> Result<()> {
    paused(async {
        const LENGTH: usize = 3;
        let outcome = dispatch(KEY, LENGTH, HALF).await?;
        let refused = outcome.refused.lock().clone();
        let run = CallLimitError::Run.to_string();
        ensure!(
            refused == [(1, run)],
            "the calls were refused {refused:?}, expected one refusal of call 2 for the run"
        );
        (outcome.check(LENGTH, HALF, |index| if index == 1 { 2 } else { 1 })).await
    })
}

/// A run whose decision exceeds its limit only by its metadata: a long key,
/// and the dedup id and the output of each message. The records fit, so the
/// held work refuses no call. The prepare at the end of the run fails
/// `Transient` before any send, so the run splits. Each message then settles
/// alone, where its decision fits. No attempt retries at the size of the run.
#[test]
fn a_run_over_its_metadata_splits_into_single_messages() -> Result<()> {
    paused(async {
        const LENGTH: usize = 8;
        let alone = longest(1)?;
        let run = longest(LENGTH)?;
        ensure!(
            run < alone,
            "a run of {LENGTH} fits a key as long as one message"
        );
        let key = "k".repeat(run + (alone - run).div_ceil(2));

        let outcome = dispatch(&key, LENGTH, 1).await?;
        let refused = outcome.refused.lock().clone();
        ensure!(refused.is_empty(), "the held work refused {refused:?}");
        outcome.check(LENGTH, 1, |_| 2).await
    })
}

/// The leaf of the fixtures. Each call sends `sends` records whose tag is
/// the event index. A refused send ends the call's sends, and the call
/// returns `Ok`, as a handler that ignores the error does.
#[derive(Clone)]
struct Flood {
    sends: usize,
    tally: Tally,
    /// The event index and the error of each refused call.
    refused: Arc<Mutex<Vec<(usize, String)>>>,
}

/// What one dispatch of [`Flood`] left.
struct Outcome {
    tally: Tally,
    refused: Arc<Mutex<Vec<(usize, String)>>>,
    aborts: usize,
    tracker: OffsetTracker,
}

impl Outcome {
    /// Checks that the event at `index` had `calls(index)` calls, that each
    /// of the `length` events published its `sends` records once, and that
    /// every offset committed. No transaction aborted, and each decision
    /// holds at most the records of one call.
    async fn check(
        self,
        length: usize,
        sends: usize,
        calls: impl Fn(usize) -> usize,
    ) -> Result<()> {
        let published = self.tally.published();
        let made = self.tally.calls.lock().clone();
        for index in 0..length {
            let tag = u8::try_from(index)?;
            let ran = made.iter().filter(|&&by| by == index).count();
            ensure!(
                ran == calls(index),
                "event {index}: {ran} calls, expected {}",
                calls(index)
            );
            let ids: Vec<_> = (published.iter())
                .filter(|(by, _)| *by == tag)
                .map(|(_, id)| id.as_str())
                .collect();
            let distinct = ids.iter().collect::<HashSet<_>>().len();
            ensure!(
                ids.len() == sends && distinct == sends,
                "event {index}: {} copies of {distinct} records, expected {sends} once",
                ids.len()
            );
        }

        ensure!(self.aborts == 0, "{} transactions aborted", self.aborts);
        let limit = TRANSACTION.records;
        for logged in self.tally.decisions.lock().iter() {
            let outputs: usize = (logged.decision.runs().iter())
                .map(|run| run.outputs.len())
                .sum();
            ensure!(
                outputs <= limit,
                "a decision holds {outputs} of {limit} records"
            );
        }
        let last = i64::try_from(length)? - 1;
        ensure!(
            self.tracker.shutdown().await == Some(last),
            "an offset never committed"
        );
        Ok(())
    }
}

impl Flood {
    /// Runs the call of `message`.
    fn call<C>(&self, context: &C, message: &ConsumerMessage<Value>) -> Result<usize, TestError>
    where
        C: EventContext<Payload = Value>,
    {
        let index = usize::try_from(message.offset()).map_err(terminal)?;
        self.tally.calls.lock().push(index);
        for at in 0..self.sends {
            let key = format!("{index}-{at}");
            let sent = context.send(Topic::from(SENDS), &key, json!({ "tag": index }));
            if let Err(error) = sent {
                self.refused.lock().push((index, error.to_string()));
                break;
            }
        }
        Ok(index)
    }
}

impl FallibleHandler for Flood {
    type Error = TestError;
    type Output = usize;
    type Payload = Value;

    fn on_message<C>(
        &self,
        context: C,
        message: ConsumerMessage<Value>,
        _demand_type: DemandType,
    ) -> impl Future<Output = Result<usize, TestError>> + Send
    where
        C: EventContext<Payload = Value>,
    {
        ready(self.call(&context, &message))
    }

    /// The fixtures send no excise.
    fn on_excise<C>(
        &self,
        _context: C,
        _message: ConsumerMessage<()>,
        _demand_type: DemandType,
    ) -> impl Future<Output = Result<usize, TestError>> + Send
    where
        C: EventContext<Payload = Value>,
    {
        ready(Err(TestError(ErrorCategory::Terminal)))
    }

    /// The fixtures fire no timer.
    fn on_timer<C>(
        &self,
        _context: C,
        _trigger: Trigger,
        _demand_type: DemandType,
    ) -> impl Future<Output = Result<usize, TestError>> + Send
    where
        C: EventContext<Payload = Value>,
    {
        ready(Err(TestError(ErrorCategory::Terminal)))
    }

    async fn shutdown(self) {}
}

/// Drains `length` messages of `key` in runs of up to `length` through
/// [`Flood`] with `sends` records for each call, on a partition that sends
/// transactionally with the default limits.
async fn dispatch(key: &str, length: usize, sends: usize) -> Result<Outcome> {
    let cells = selected::cells(&MemoryCellStore::new(MemoryCells::new()), false)?;
    let dedup = MemoryDeduplicationStore::new();
    let segment = Uuid::new_v4();
    let tracker = tracker(length);
    let queue = events(key, length, &tracker).await?;

    let tally = Tally::default();
    let flood = Flood {
        sends,
        tally: tally.clone(),
        refused: Arc::default(),
    };
    let decisions = Decisions::new(&cells, tally.decisions.clone()).await?;
    let coordinator = coordinator(
        client(&tally.broker, Limits::DEFAULT)?,
        Owner::default(),
        decisions,
        row(),
        WINDOW,
        Limits::DEFAULT,
    );
    let coordinator = Watched::new(coordinator.await?);
    let seen = coordinator.seen();
    let manager = transactional_test_manager(
        cells,
        dedup.clone(),
        registry()?,
        segment,
        (),
        MemoryLoader::<Value>::new(),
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
    let producer = tally.producer.clone();
    let handler = retry(DeduplicationHandler {
        inner: LeafHandler::with_tables(flood.clone(), (), producer, FlushBudget::DEFAULT),
        store: dedup,
    })?;
    drain(queue, Runs::new(length), &handler, services).await;

    Ok(Outcome {
        tally,
        refused: flood.refused,
        aborts: seen.aborts(),
        tracker,
    })
}

/// One message event of `key` for each offset `0..length`.
async fn events(key: &str, length: usize, tracker: &OffsetTracker) -> Result<VecDeque<Event>> {
    let mut queue = VecDeque::with_capacity(length);
    for offset in 0..i64::try_from(length)? {
        let value = ConsumerMessageValue {
            key: Arc::from(key),
            offset,
            payload: json!({ "id": format!("e{offset}") }),
            ..Default::default()
        };
        let message = create_answering_message(value, None)?;
        let message = message.into_uncommitted(tracker.take(offset).await?);
        queue.push_back(UncommittedEvent::Message(message));
    }
    Ok(queue)
}

/// The longest key whose run of `messages` messages, with one record each
/// and no staged collection, has a decision within the default limits.
fn longest(messages: usize) -> Result<usize> {
    let destinations = [Destination {
        name: Topic::from(SENDS),
    }];
    let fits = |length: usize| {
        let key = Arc::from("k".repeat(length));
        let run = Run::planned_len(&key, Source::messages_len(messages), Stage::staged_len([]));
        Decision::check_planned(VERSION, &destinations, run, messages, Limits::DEFAULT).is_ok()
    };
    let (mut low, mut high) = (0, DECISION_BYTES);
    if !fits(low) || fits(high) {
        bail!("no key length bounds a run of {messages} messages");
    }
    // `low` fits and `high` does not.
    while high - low > 1 {
        let middle = low + (high - low) / 2;
        if fits(middle) {
            low = middle;
        } else {
            high = middle;
        }
    }
    Ok(low)
}
