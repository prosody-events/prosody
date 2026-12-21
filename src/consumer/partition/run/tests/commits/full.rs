//! Runs whose calls fit alone, but not in one transaction together, on a
//! partition that sends transactionally.
//!
//! The checks count the bytes of each record from what the broker holds: its
//! key, its payload, and each header. The reservation of the record must
//! count the same bytes, with the allowance for the trace headers.

use std::collections::{HashSet, VecDeque};
use std::future::ready;
use std::str::from_utf8;
use std::sync::Arc;

use color_eyre::eyre::{OptionExt, Result, bail, ensure};
use parking_lot::Mutex;
use serde_json::{Value, json};
use uuid::Uuid;

use super::super::{Event, drain, registry, tracker};
use super::selected::{self, Decisions, WINDOW, row};
use super::{KEY, SENDS, Tally, terminal};
use crate::batch::{CallLimitError, Record};
use crate::consumer::DemandType;
use crate::consumer::event_context::EventContext;
use crate::consumer::message::{ConsumerMessage, ConsumerMessageValue, UncommittedEvent};
use crate::consumer::middleware::deduplication::{DeduplicationHandler, MemoryDeduplicationStore};
use crate::consumer::middleware::providers::LeafHandler;
use crate::consumer::middleware::scheduler::{SchedulerConfiguration, SchedulerMiddleware};
use crate::consumer::middleware::tests::test_support::faults::retry;
use crate::consumer::middleware::tests::test_support::{
    TestError, create_answering_message, paused,
};
use crate::consumer::middleware::{
    FallibleCloneProvider, FallibleHandler, FallibleHandlerProvider, HandlerMiddleware,
};
use crate::consumer::partition::Stop;
use crate::consumer::partition::dispatch::Services;
use crate::consumer::partition::keyed::Runs;
use crate::consumer::partition::offsets::OffsetTracker;
use crate::consumer::startup::FlushBudget;
use crate::decision::limits::{DECISION_BYTES, Limits, TRANSACTION};
use crate::decision::{Decision, Destination, Run, Source, Stage};
use crate::error::ErrorCategory;
use crate::loader::{MemoryLoader, RawRecord};
use crate::producer::transaction::Transactions;
use crate::record::{RECORD_ID_HEADER, RecordId};
use crate::state::manager::transactional_test_manager;
use crate::state::memory::{MemoryCellStore, MemoryCells};
use crate::telemetry::Telemetry;
use crate::tests::transactional::broker::{Broker, Owner, client, coordinator};
use crate::tests::transactional::probes::Watched;
use crate::timers::Trigger;
use crate::timers::test_support::setup_timer_manager;
use crate::{SOURCE_SYSTEM_HEADER, Topic};

/// The dedup version of the test coordinator. The decision of each run
/// holds it.
const VERSION: &str = "v1";

/// The records of each call of a full run: more than half of the call limit,
/// so two calls do not fit in one transaction.
const HALF: usize = TRANSACTION.records / 2 + 1;

/// The least key of a small call whose excess is in bytes. The large call
/// leaves less room than this in one transaction.
const PADDED: usize = 4_096;

/// The trace allowance of a record with no trace parent: `header_bytes`
/// counts the name and the 55-byte value of a W3C `traceparent`, and the name
/// of an empty `tracestate`, which the model broker never writes.
const TRACE: usize = "traceparent".len() + 55 + "tracestate".len();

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
        let outcome = dispatch(KEY, &[Shape::records(HALF); LENGTH]).await?;
        let refused = outcome.flood.refused.lock().clone();
        let run = CallLimitError::Run.to_string();
        ensure!(
            refused == [(1, run)],
            "the calls were refused {refused:?}, expected one refusal of call 2 for the run"
        );
        (outcome.check(|index| if index == 1 { 2 } else { 1 })).await
    })
}

/// A run of three messages whose call 2 is larger than call 1 and call 3. Call
/// 2 fits alone, but not in the transaction of call 1: once by its records
/// alone, and once by its bytes alone. Its handler ignores the refusal, and the
/// call still fails. Call 1 settles first. Message 2 then publishes alone, in
/// one transaction with one decision, and message 3 follows. No call overtakes
/// an earlier one.
#[test]
fn a_large_call_between_small_calls_waits_for_the_earlier_call() -> Result<()> {
    let small = Shape {
        records: 1,
        key: PADDED,
    };
    // Two records, each with a key of half the byte limit less half of
    // `PADDED`, leave less room than one small call.
    let large = Shape {
        records: 2,
        key: (TRANSACTION.bytes - PADDED) / 2,
    };
    let records = Shape::records(TRANSACTION.records);
    for shapes in [
        [Shape::records(1), records, Shape::records(1)],
        [small, large, small],
    ] {
        paused(async {
            let outcome = dispatch(KEY, &shapes).await?;
            let refused = outcome.flood.refused.lock().clone();
            let run = CallLimitError::Run.to_string();
            ensure!(
                refused == [(1, run)],
                "the calls {shapes:?} were refused {refused:?}, expected one refusal of call 2"
            );
            let decided: Vec<usize> = (outcome.flood.tally.decisions.lock().iter())
                .map(|logged| outputs(&logged.decision))
                .collect();
            ensure!(
                decided == shapes.map(|shape| shape.records),
                "the calls {shapes:?} published in decisions of {decided:?} records"
            );
            (outcome.check(|index| if index == 1 { 2 } else { 1 })).await
        })?;
    }
    Ok(())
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

        let outcome = dispatch(&key, &[Shape::records(1); LENGTH]).await?;
        let refused = outcome.flood.refused.lock().clone();
        ensure!(refused.is_empty(), "the held work refused {refused:?}");
        outcome.check(|_| 2).await
    })
}

/// The sends of one call: `records` records, each with a key of at least
/// `key` bytes.
#[derive(Clone, Copy, Debug)]
struct Shape {
    records: usize,
    key: usize,
}

/// The leaf of the fixtures. The call of the event at each index sends the
/// records of its [`Shape`], whose tag is the index. A refused send ends the
/// call's sends, and the call returns `Ok`, as a handler that ignores the
/// error does.
#[derive(Clone)]
struct Flood {
    shapes: Arc<[Shape]>,
    /// Shares the buffer permit of the first message across its run.
    first: ConsumerMessage<Value>,
    tally: Tally,
    /// The event index and the error of each refused call.
    refused: Arc<Mutex<Vec<(usize, String)>>>,
    /// The client of the partition, which counts its reservations.
    transactions: Arc<Transactions<Broker>>,
    /// The reservations and the decisions of the partition when each call
    /// started.
    started: Arc<Mutex<Vec<(usize, usize)>>>,
}

/// What one dispatch of [`Flood`] left.
struct Outcome {
    flood: Flood,
    aborts: usize,
    tracker: OffsetTracker,
}

impl Outcome {
    /// Checks that the event at `index` had `calls(index)` calls, that each
    /// event published the records of its shape once, in event order, and
    /// that every offset committed. No transaction aborted, and each decision
    /// holds at most the records of one call. The reservation of each record
    /// counted the bytes that the broker holds. Each run reserved once.
    async fn check(self, calls: impl Fn(usize) -> usize) -> Result<()> {
        let published = self.flood.tally.published();
        let mut tags: Vec<u8> = published.iter().map(|(tag, _)| *tag).collect();
        tags.dedup();
        ensure!(
            tags.is_sorted(),
            "a later call overtook an earlier one: the broker published the tags {tags:?}"
        );
        for raw in self.flood.tally.broker.committed() {
            let (stored, reserved) = (stored(&raw), reserved(&raw)?);
            ensure!(
                reserved == stored + TRACE,
                "the broker holds a record of {stored} bytes, but its reservation counted \
                 {reserved}, not {stored} and {TRACE} for the trace headers"
            );
        }
        // A run reserves once, at its end. Between its calls it holds no
        // scheduler permit and no reservation.
        let started = self.flood.started.lock().clone();
        ensure!(
            started
                .iter()
                .all(|(reserved, decided)| reserved == decided),
            "a call started while a run held a reservation with no decision: {started:?}"
        );
        let decided = self.flood.tally.decisions.lock().len();
        let reserved = self.flood.transactions.reservations();
        ensure!(
            reserved == decided,
            "the runs made {reserved} reservations for {decided} decisions"
        );
        let made = self.flood.tally.calls.lock().clone();
        for (index, shape) in self.flood.shapes.iter().enumerate() {
            let sends = shape.records;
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
        for logged in self.flood.tally.decisions.lock().iter() {
            let held = outputs(&logged.decision);
            ensure!(held <= limit, "a decision holds {held} of {limit} records");
        }
        let last = i64::try_from(self.flood.shapes.len())? - 1;
        ensure!(
            self.tracker.shutdown().await == Some(last),
            "an offset never committed"
        );
        Ok(())
    }
}

impl Shape {
    /// `records` records with short keys.
    const fn records(records: usize) -> Self {
        Self { records, key: 0 }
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
        let decided = self.tally.decisions.lock().len();
        if index == 1 && decided == 0 {
            assert!(
                !self.first.is_released(),
                "the prefix lost its input permit between calls"
            );
        }
        (self.started.lock()).push((self.transactions.reservations(), decided));
        let shape = self.shapes[index];
        for at in 0..shape.records {
            // A format width stops at `u16::MAX`, so the padding repeats a
            // digit.
            let key = format!("{index}-{at}-{}", "0".repeat(shape.key));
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

/// Drains one message of `key` for each of `shapes`, in runs of up to all of
/// them, through [`Flood`], on a partition that sends transactionally with the
/// default limits.
async fn dispatch(key: &str, shapes: &[Shape]) -> Result<Outcome> {
    let length = shapes.len();
    let cells = selected::cells(&MemoryCellStore::new(MemoryCells::new()), false)?;
    let dedup = MemoryDeduplicationStore::new();
    let segment = Uuid::new_v4();
    let tracker = tracker(length);
    let queue = events(key, length, &tracker).await?;

    let Some(UncommittedEvent::Message(first)) = queue.front() else {
        bail!("the run needs a first message");
    };
    let tally = Tally::default();
    let flood = Flood {
        shapes: Arc::from(shapes),
        first: first.message().clone(),
        tally: tally.clone(),
        refused: Arc::default(),
        transactions: client(&tally.broker, Limits::DEFAULT)?,
        started: Arc::default(),
    };
    let decisions = Decisions::new(&cells, tally.decisions.clone()).await?;
    let coordinator = coordinator(
        flood.transactions.clone(),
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
    let leaf = LeafHandler::with_tables(flood.clone(), (), producer, FlushBudget::DEFAULT);
    let config = SchedulerConfiguration::builder()
        .max_concurrency(1)
        .build()?;
    let scheduler = SchedulerMiddleware::new(&config, &Telemetry::new())?;
    let provider = scheduler.with_provider(FallibleCloneProvider::new(leaf));
    let handler = retry(DeduplicationHandler {
        inner: provider.handler_for_partition("test-topic".into(), 0),
        store: dedup,
    })?;
    drain(queue, Runs::new(length), &handler, services).await;
    ensure!(flood.first.is_released(), "the run kept its input permit");

    Ok(Outcome {
        flood,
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

/// The records that `decision` publishes.
pub(super) fn outputs(decision: &Decision) -> usize {
    decision.runs().iter().map(|run| run.outputs.len()).sum()
}

/// The bytes of `raw` as the broker holds it: its key, its payload, and the
/// name and value of each header.
fn stored(raw: &RawRecord) -> usize {
    let len = |bytes: Option<&[u8]>| bytes.map_or(0, <[u8]>::len);
    let headers = (raw.headers.iter()).map(|(name, value)| name.len() + len(value.as_deref()));
    len(raw.key.as_deref()) + len(raw.payload.as_deref()) + headers.sum::<usize>()
}

/// The bytes that the reservation of `raw` counted: the measure of the held
/// record, with the record id and the source system of its headers.
fn reserved(raw: &RawRecord) -> Result<usize> {
    let key = from_utf8(raw.key.as_deref().unwrap_or_default())?;
    let id = RecordId::from(header(raw, RECORD_ID_HEADER)?);
    let record = Record::new(raw.topic, key, raw.payload.clone(), id);
    Ok(record.bytes(header(raw, SOURCE_SYSTEM_HEADER)?))
}

/// The value of the header `name` of `raw`.
fn header<'a>(raw: &'a RawRecord, name: &str) -> Result<&'a str> {
    let value = (raw.headers.iter())
        .find(|(by, _)| &**by == name)
        .and_then(|(_, value)| value.as_deref())
        .ok_or_eyre("a broker record lacks a header")?;
    Ok(from_utf8(value)?)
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
