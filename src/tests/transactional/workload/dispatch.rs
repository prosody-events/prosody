//! One dispatch of the workload handler, and what it observed.
//!
//! The handler call sets the ledger and one index entry, and holds one send
//! for each output key. Retry, the leaf handler and the settle boundary run
//! it over the coordinator. A gate parks the ledger promotion after the
//! decision, while the transaction is open. During the hold, the run sends an
//! ordinary record to the destination partition and to a control partition.
//! The gate then opens, and the run reads both partitions.

use super::super::broker::Owner;
use super::super::fixture::{Fixture, GUARD, LEDGER, index, ledger};
use super::super::oracle::{Call, Op, State, expect};
use super::Case;
use super::counted::{Counted, Log};
use super::member::{Probe, Timed, Transaction};
use super::reader::{ORDINARY, Ordinary, Reader, Seen, WARM, delay, joined};
use crate::KafkaCluster;
use crate::codec::JsonCodec;
use crate::consumer::event_context::EventContext;
use crate::consumer::message::{ConsumerMessage, ConsumerMessageValue};
use crate::consumer::middleware::deduplication::DeduplicationHandler;
use crate::consumer::middleware::tests::test_support::faults::retry;
use crate::consumer::middleware::tests::test_support::{
    MockEventContext, TestError, create_test_message_from,
};
use crate::consumer::middleware::{FallibleHandler, LeafHandler};
use crate::consumer::partition::offsets::OffsetTracker;
use crate::consumer::startup::FlushBudget;
use crate::consumer::{DemandType, EventHandler};
use crate::coordinator::{Coordinator, Destinations, Settings};
use crate::decision::SegmentKey;
use crate::decision::limits::Limits;
use crate::decision::store::{DecisionStore, DecisionWriter, Pending};
use crate::error::ErrorCategory;
use crate::producer::transaction::{KafkaFactory, TransactionConfiguration, Transactions};
use crate::producer::{ProducerConfiguration, ProsodyProducer};
use crate::state::StateName;
use crate::state::descriptor::Registered;
use crate::telemetry::Telemetry;
use crate::test_util::kafka::{BOOTSTRAP, create_topic, delete_topic};
use crate::timers::Trigger;
use crate::timers::duration::CompactDuration;
use crate::{Offset, Topic};
use bytes::Bytes;
use color_eyre::eyre::{Result, eyre};
use crossbeam_utils::CachePadded;
use serde_json::{Value, json};
use std::future::{Future, ready};
use std::num::NonZeroU16;
use std::process::{Command, id};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::task::{JoinError, JoinHandle, block_in_place, spawn};
use tokio::time::timeout;
use tokio::{pin, select};
use uuid::Uuid;

/// The key of the source event and of its state.
pub(super) const KEY: &str = "test-key";

/// The event of the dispatch.
pub(super) const EVENT: u128 = 11;

/// The source system of the workload records.
const SOURCE: &str = "tx-workload";

/// The index entry that the call sets.
const ENTRY: &str = "call";

/// The recovery window of the coordinator, in seconds.
const WINDOW: u32 = 600;

/// The transaction timeout of the producers.
pub(super) const TIMEOUT: Duration = Duration::from_secs(60);

/// The transaction timeout of a run whose broker aborts by timeout.
pub(super) const EXPIRY: Duration = Duration::from_secs(3);

/// How the broker ends the transaction of a run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Fault {
    /// The transaction commits.
    None,
    /// The broker aborts the transaction in place of its commit.
    Abort,
    /// The transaction outlives its [`EXPIRY`] while a promotion holds, so the
    /// broker aborts it. The commit then fails.
    Timeout,
}

/// The handler of the workload. Each call sends the outputs of `case` with
/// the keys of `lane`.
#[derive(Clone)]
pub(super) struct Writer {
    pub(super) destination: Topic,
    pub(super) case: Case,
    pub(super) lane: usize,
    pub(super) calls: Arc<AtomicUsize>,
}

/// The client factory of transactional producers, which writes the source
/// system and trace headers of each record.
pub(super) type Factory = KafkaFactory<JsonCodec>;

/// The transactional producers of one client.
pub(super) type Pool = Arc<Transactions<Timed<Factory>>>;

/// Everything that one run observed.
#[derive(Debug)]
pub(super) struct Observed {
    /// The handler calls.
    pub(super) calls: usize,
    /// The operations on the decision store, from the idle row on.
    pub(super) log: Log,
    /// The transactions that ended.
    pub(super) transactions: Vec<Transaction>,
    /// The committed records of the destination before the ordinary record.
    pub(super) outputs: Vec<Seen>,
    /// The delay of the ordinary record on the destination partition.
    pub(super) delay: Duration,
    /// The delay of the ordinary record on the control partition.
    pub(super) control: Duration,
    /// Whether the call reached the decision and opened the gate.
    pub(super) decided: bool,
    /// The committed state of both collections.
    pub(super) state: State,
    /// The state that the call leaves when it commits.
    pub(super) expected: State,
    /// The committed source offset, if any.
    pub(super) source: Option<Offset>,
    /// The segment row after the dispatch.
    pub(super) pending: Pending,
    /// The resident memory of the process before the call, while the
    /// transaction was open, and after the dispatch, in KiB.
    pub(super) rss: [u64; 3],
}

impl FallibleHandler for Writer {
    type Error = TestError;
    type Output = ();
    type Payload = Value;

    async fn on_message<C>(
        &self,
        context: C,
        _message: ConsumerMessage<Value>,
        _demand_type: DemandType,
    ) -> Result<(), TestError>
    where
        C: EventContext<Payload = Value>,
    {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let count = json!(self.case.records);
        let ledger = context.state(Registered::new(ledger())).map_err(failed)?;
        ledger.set(count.clone()).await.map_err(failed)?;
        let index = context.state(Registered::new(index())).map_err(failed)?;
        index.set(ENTRY, count).await.map_err(failed)?;

        let pad = Value::from("x".repeat(self.case.pad));
        let last = Value::from("x".repeat(self.case.pad + self.case.rest));
        for n in 0..self.case.records {
            let padding = if n + 1 == self.case.records {
                &last
            } else {
                &pad
            };
            let payload = json!({ "n": n, "pad": padding.clone() });
            context
                .send(self.destination, &output_key(self.lane, n), payload)
                .map_err(failed)?;
        }
        Ok(())
    }

    fn on_excise<C>(
        &self,
        _context: C,
        _message: ConsumerMessage<()>,
        _demand_type: DemandType,
    ) -> impl Future<Output = Result<(), TestError>> + Send
    where
        C: EventContext<Payload = Value>,
    {
        ready(Err(TestError(ErrorCategory::Permanent)))
    }

    fn on_timer<C>(
        &self,
        _context: C,
        _trigger: Trigger,
        _demand_type: DemandType,
    ) -> impl Future<Output = Result<(), TestError>> + Send
    where
        C: EventContext<Payload = Value>,
    {
        ready(Err(TestError(ErrorCategory::Permanent)))
    }

    async fn shutdown(self) {}
}

/// Runs `case` once over `store`, on new destination and control topics,
/// and deletes both topics on every path. `fault` decides how the broker ends
/// the transaction after the decision.
pub(super) async fn run<S>(case: Case, store: S, fault: Fault) -> Result<Observed>
where
    S: DecisionStore + Clone,
{
    let destination = format!("tx-workload-{}", Uuid::new_v4());
    let control = format!("tx-workload-control-{}", Uuid::new_v4());
    create_topic(&destination, 1).await?;
    let observed = async {
        create_topic(&control, 1).await?;
        let observed = Box::pin(dispatch(case, store, fault, &destination, &control)).await;
        delete_topic(&control).await?;
        observed
    }
    .await;
    delete_topic(&destination).await?;
    observed
}

/// The dispatch of [`run`] on its topics.
async fn dispatch<S>(
    case: Case,
    store: S,
    fault: Fault,
    destination: &str,
    control: &str,
) -> Result<Observed>
where
    S: DecisionStore + Clone,
{
    let topic = Topic::from(destination);
    let fixture = Fixture::new(&format!("tx_workload_{}", Uuid::new_v4().simple()))?;
    let gate = fixture.holds.promotion(&StateName::try_new(LEDGER)?);
    gate.arm(1);

    // Both readers return a first record before the call starts, so their
    // startup is outside each delay.
    let ordinary = Ordinary::new()?;
    let (outputs, control_read) = (Reader::open(destination)?, Reader::open(control)?);
    for (topic, reader) in [(destination, &outputs), (control, &control_read)] {
        ordinary.send(topic, WARM).await?;
        reader.until(WARM, 1).await?;
    }

    let decisions = Counted::new(store);
    let segment = SegmentKey::new("test-topic".into(), 0, &Uuid::new_v4().to_string());
    decisions.write(segment, Bytes::new()).await?;
    let probe = Arc::new(Probe::default());
    if fault == Fault::Abort {
        probe.abort_next();
    }
    let limits = case.limits()?;
    let expiry = if fault == Fault::Timeout {
        EXPIRY
    } else {
        TIMEOUT
    };
    let pool = pool(limits, expiry, NonZeroU16::MIN, &probe)?;
    let coordinator = coordinator(limits, pool, &decisions, segment).await?;

    let calls = Arc::new(AtomicUsize::new(0));
    let writer = Writer {
        destination: topic,
        case,
        lane: 0,
        calls: calls.clone(),
    };
    let before = rss()?;
    let Started {
        handle, tracker, ..
    } = start(&fixture, coordinator, writer, KEY, EVENT).await?;
    pin!(handle);
    let entered = gate.entered();
    pin!(entered);
    let decided = timeout(GUARD, async {
        select! {
            () = &mut entered => Ok(true),
            ended = &mut handle => ended.map(|()| false),
        }
    })
    .await
    .map_err(|_| eyre!("the call neither decided nor ended"))??;
    let open = rss()?;

    let read = spawn(async move { outputs.until(ORDINARY, case.records + 2).await });
    let control_read = spawn(async move { control_read.until(ORDINARY, 1).await });
    let sent = ordinary.send(destination, ORDINARY).await?;
    let control_sent = ordinary.send(control, ORDINARY).await?;
    let control_delay = delay(&joined(control_read).await?, control_sent)?;

    // A broker abort by timeout ends the transaction while the gate holds, and
    // lets the ordinary record through. The delay is then the wait for that
    // abort. Otherwise the gate opens now.
    let mut read = if fault == Fault::Timeout && decided {
        let read = joined(read).await?;
        gate.release();
        finished(handle).await?;
        read
    } else {
        gate.release();
        if decided {
            finished(handle).await?;
        }
        joined(read).await?
    };
    let delay = delay(&read, sent)?;
    read.retain(|seen| seen.key != ORDINARY && seen.key != WARM);

    let log = decisions.log();
    let (_, pending) = DecisionWriter::open(decisions, segment, limits).await?;
    let expected = expect([&call(case)]);
    Ok(Observed {
        calls: calls.load(Ordering::SeqCst),
        log,
        transactions: probe.ended(),
        outputs: read,
        delay,
        control: control_delay,
        decided,
        state: fixture.committed(expected.keys()).await?,
        expected,
        source: tracker.shutdown().await,
        pending,
        rss: [before, open, rss()?],
    })
}

/// A started dispatch.
pub(super) struct Started {
    /// The task of the dispatch.
    pub(super) handle: JoinHandle<()>,
    /// The offsets of the source partition.
    pub(super) tracker: OffsetTracker,
    /// A context that shares the cancel signal of the dispatch.
    pub(super) cancel: MockEventContext,
}

/// Starts one event for the source `key` as event `event`. Its partition
/// sends through `coordinator`, and `writer` handles it. The dedup filter of
/// the fixture skips an event that it recorded.
pub(super) async fn start<S: DecisionStore + Clone>(
    fixture: &Fixture,
    coordinator: Coordinator<Timed<Factory>, Owner, Counted<S>>,
    writer: Writer,
    key: &str,
    event: u128,
) -> Result<Started> {
    let input = ConsumerMessageValue {
        partition: i32::try_from(writer.lane)?,
        key: key.into(),
        ..ConsumerMessageValue::default()
    };
    let inner = LeafHandler::with_tables(writer, (), outbox()?, FlushBudget::DEFAULT);
    let store = fixture.dedup();
    let handler = retry(DeduplicationHandler { inner, store })?;
    let tracker = OffsetTracker::new(
        input.topic,
        input.partition,
        10,
        Duration::from_mins(1),
        Arc::new(CachePadded::new(AtomicUsize::new(0))),
    );
    let offset = tracker.take(input.offset).await?;
    let message = create_test_message_from(input)?.into_uncommitted(offset);
    let cancel = MockEventContext::new();
    let context = cancel
        .clone()
        .with_session(fixture.session(key, event, coordinator));
    let handle = spawn(async move {
        EventHandler::on_message(&handler, context, message, DemandType::Normal).await;
    });
    Ok(Started {
        handle,
        tracker,
        cancel,
    })
}

/// A pool of at most `leases` producers under `limits`, whose transactions
/// expire after `expiry`. Its producers report to `probe`.
pub(super) fn pool(
    limits: Limits,
    expiry: Duration,
    leases: NonZeroU16,
    probe: &Arc<Probe>,
) -> Result<Pool> {
    let config = TransactionConfiguration {
        max_concurrent_transactions: leases,
        timeout: expiry,
        capacity: limits.queue(),
    };
    let factory = KafkaFactory::new(&producer()?, &config, Telemetry::new().sender())?;
    let factory = Timed::new(factory, probe.clone());
    Ok(Arc::new(Transactions::new(factory, config)?))
}

/// A coordinator under `limits` over the producers of `transactions`. It
/// saves its decisions in the idle row `segment` of `decisions`.
pub(super) async fn coordinator<S: DecisionStore + Clone>(
    limits: Limits,
    transactions: Pool,
    decisions: &Counted<S>,
    segment: SegmentKey,
) -> Result<Coordinator<Timed<Factory>, Owner, Counted<S>>> {
    let (writer, pending) = DecisionWriter::open(decisions.clone(), segment, limits).await?;
    if pending != Pending::Idle {
        return Err(eyre!("the segment row is not idle"));
    }
    Ok(Coordinator::new(
        transactions,
        Owner::default(),
        writer,
        segment,
        settings(limits),
    ))
}

/// The coordinator settings of every owner of a workload partition under
/// `limits`.
pub(super) fn settings(limits: Limits) -> Settings {
    Settings {
        destinations: Destinations::new(),
        version: Arc::from("v1"),
        window: CompactDuration::new(WINDOW),
        limits,
    }
}

/// Waits for the dispatch `handle` under the hang-guard.
pub(super) async fn finished(handle: impl Future<Output = Result<(), JoinError>>) -> Result<()> {
    timeout(GUARD, handle)
        .await
        .map_err(|_| eyre!("the dispatch never finished"))??;
    Ok(())
}

/// The producer that builds the held records of the handler.
fn outbox() -> Result<Arc<ProsodyProducer<JsonCodec>>> {
    Ok(Arc::new(ProsodyProducer::new(
        &producer()?,
        Telemetry::new().sender(),
    )?))
}

/// The producer settings of the workload client.
fn producer() -> Result<ProducerConfiguration> {
    let kafka = KafkaCluster::new(vec![BOOTSTRAP.to_owned()])?;
    Ok(ProducerConfiguration::builder()
        .source_system(SOURCE)
        .build(&kafka)?)
}

/// The state change of the call of `case`.
pub(super) fn call(case: Case) -> Call {
    let count = json!(case.records);
    Call {
        key: KEY.to_owned(),
        ops: vec![
            Op::Ledger(count.clone()),
            Op::Index(ENTRY.to_owned(), count),
        ],
    }
}

/// The key of output `n` of `lane`.
pub(super) fn output_key(lane: usize, n: usize) -> String {
    format!("out-{lane}-{n:05}")
}

/// The resident memory of this process, in KiB.
pub(super) fn rss() -> Result<u64> {
    let output = block_in_place(|| {
        Command::new("ps")
            .args(["-o", "rss=", "-p", &id().to_string()])
            .output()
    })?;
    Ok(String::from_utf8(output.stdout)?.trim().parse()?)
}

/// Maps a failure of the handler call to a permanent test error.
fn failed<E>(_: E) -> TestError {
    TestError(ErrorCategory::Permanent)
}
