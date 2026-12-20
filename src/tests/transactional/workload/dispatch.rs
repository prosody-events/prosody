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
use super::kafka::{Kafka, SOURCE};
use super::member::{Probe, Timed, Transaction};
use super::reader::{ORDINARY, Ordinary, Reader, Seen, delay};
use crate::codec::JsonCodec;
use crate::consumer::event_context::EventContext;
use crate::consumer::message::ConsumerMessage;
use crate::consumer::middleware::tests::test_support::faults::retry;
use crate::consumer::middleware::tests::test_support::{
    MockEventContext, TestError, create_test_message,
};
use crate::consumer::middleware::{FallibleHandler, LeafHandler};
use crate::consumer::partition::offsets::OffsetTracker;
use crate::consumer::startup::FlushBudget;
use crate::consumer::{DemandType, EventHandler};
use crate::coordinator::{Coordinator, Settings};
use crate::decision::limits::Limits;
use crate::decision::store::{DecisionStore, DecisionWriter, Pending};
use crate::decision::{Destination, SegmentKey, TopicId};
use crate::error::ErrorCategory;
use crate::producer::transaction::{TransactionConfiguration, Transactions};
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
use tokio::task::{block_in_place, spawn};
use tokio::time::timeout;
use tokio::{pin, select};
use uuid::Uuid;

/// The key of the source event and of its state.
const KEY: &str = "test-key";

/// The event of the dispatch.
const EVENT: u128 = 11;

/// The index entry that the call sets.
const ENTRY: &str = "call";

/// The recovery window of the coordinator, in seconds.
const WINDOW: u32 = 600;

/// The transaction timeout of the producers.
const TIMEOUT: Duration = Duration::from_secs(60);

/// The handler of the workload.
#[derive(Clone)]
struct Writer {
    destination: Topic,
    case: Case,
    calls: Arc<AtomicUsize>,
}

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
        for n in 0..self.case.records {
            let payload = json!({ "n": n, "pad": pad.clone() });
            context
                .send(self.destination, &output_key(n), payload)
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
/// and deletes both topics on every path. When `abort` is set, the broker
/// aborts the transaction after the decision.
pub(super) async fn run<S>(case: Case, store: S, abort: bool) -> Result<Observed>
where
    S: DecisionStore + Clone,
{
    let destination = format!("tx-workload-{}", Uuid::new_v4());
    let control = format!("tx-workload-control-{}", Uuid::new_v4());
    create_topic(&destination, 1).await?;
    let observed = async {
        create_topic(&control, 1).await?;
        let observed = Box::pin(dispatch(case, store, abort, &destination, &control)).await;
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
    abort: bool,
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

    let decisions = Counted::new(store);
    let segment = SegmentKey::new("test-topic".into(), 0, &Uuid::new_v4().to_string());
    decisions.write(segment, Bytes::new()).await?;
    let probe = Arc::new(Probe::default());
    if abort {
        probe.abort_next();
    }
    let limits = case.limits()?;
    let coordinator = coordinator(limits, topic, &probe, &decisions, segment).await?;

    let calls = Arc::new(AtomicUsize::new(0));
    let writer = Writer {
        destination: topic,
        case,
        calls: calls.clone(),
    };
    let leaf = LeafHandler::with_tables(writer, (), outbox()?, FlushBudget::DEFAULT);
    let handler = retry(leaf)?;
    let tracker = OffsetTracker::new(
        "test-topic".into(),
        0,
        10,
        Duration::from_mins(1),
        Arc::new(CachePadded::new(AtomicUsize::new(0))),
    );
    let message = create_test_message()?.into_uncommitted(tracker.take(0).await?);
    let context = MockEventContext::new().with_session(fixture.session(KEY, EVENT, coordinator));

    let before = rss()?;
    let handle = spawn(async move {
        EventHandler::on_message(&handler, context, message, DemandType::Normal).await;
    });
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

    let ordinary = Ordinary::new()?;
    let (outputs, control_read) = (Reader::open(destination)?, Reader::open(control)?);
    let sent = ordinary.send(destination).await?;
    let control_sent = ordinary.send(control).await?;
    let control_delay = delay(&control_read.until(ORDINARY, 1).await?, control_sent)?;
    let read = spawn(async move { outputs.until(ORDINARY, case.records + 1).await });
    gate.release();
    if decided {
        timeout(GUARD, handle)
            .await
            .map_err(|_| eyre!("the dispatch never finished"))??;
    }
    let mut read = timeout(GUARD, read)
        .await
        .map_err(|_| eyre!("the destination reader never finished"))???;
    let delay = delay(&read, sent)?;
    read.retain(|seen| seen.key != ORDINARY);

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

/// A coordinator under `limits` that publishes to `topic` and saves its
/// decisions in the idle row `segment` of `decisions`.
async fn coordinator<S: DecisionStore + Clone>(
    limits: Limits,
    topic: Topic,
    probe: &Arc<Probe>,
    decisions: &Counted<S>,
    segment: SegmentKey,
) -> Result<Coordinator<Timed<Kafka>, Owner, Counted<S>>> {
    let config = TransactionConfiguration {
        max_concurrent_transactions: NonZeroU16::MIN,
        timeout: TIMEOUT,
        capacity: limits.queue(),
    };
    let factory = Timed::new(Kafka::new(TIMEOUT), probe.clone());
    let transactions = Arc::new(Transactions::new(factory, config)?);
    let destination = Destination {
        name: topic,
        id: TopicId::from(Uuid::new_v4()),
    };
    let (writer, pending) = DecisionWriter::open(decisions.clone(), segment, limits).await?;
    if pending != Pending::Idle {
        return Err(eyre!("the segment row is not idle"));
    }
    let settings = Settings {
        destinations: Arc::from([destination]),
        version: Arc::from("v1"),
        window: CompactDuration::new(WINDOW),
        limits,
    };
    Ok(Coordinator::new(
        transactions,
        Owner::default(),
        writer,
        segment,
        settings,
    ))
}

/// The producer that builds the held records of the handler.
fn outbox() -> Result<Arc<ProsodyProducer<JsonCodec>>> {
    let config = ProducerConfiguration::builder()
        .bootstrap_servers(vec![BOOTSTRAP.to_owned()])
        .source_system(SOURCE)
        .build()?;
    Ok(Arc::new(ProsodyProducer::new(
        &config,
        Telemetry::new().sender(),
    )?))
}

/// The state change of the call of `case`.
fn call(case: Case) -> Call {
    let count = json!(case.records);
    Call {
        key: KEY.to_owned(),
        ops: vec![
            Op::Ledger(count.clone()),
            Op::Index(ENTRY.to_owned(), count),
        ],
    }
}

/// The key of output `n`.
pub(super) fn output_key(n: usize) -> String {
    format!("out-{n:05}")
}

/// The resident memory of this process, in KiB.
fn rss() -> Result<u64> {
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
