//! The held send of a real handler stays hidden until every promotion of its
//! stage finishes, and a failed attempt aborts its transaction before the
//! next attempt starts.
//!
//! One handler call sets the ledger and an index entry, and sends one record.
//! Retry, the leaf handler and the settle boundary run it over the
//! transactional coordinator. The tests read the broker, the committed state,
//! the dedup record, and the source offset. They share no step with the
//! coordinator.

use super::broker::{Broker, Owner, Seen};
use super::fixture::{Fixture, GUARD, INDEX, LEDGER, index, ledger};
use super::oracle::{Call, Op, State, expect};
use crate::batch::tests::held::model::Model;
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
use crate::coordinator::Coordinator;
use crate::decision::limits::CLIENT;
use crate::decision::store::{DecisionStore, DecisionWriter, MemoryDecisionStore, Pending};
use crate::decision::{Destination, SegmentKey, TopicId};
use crate::error::ErrorCategory;
use crate::producer::transaction::{TransactionConfiguration, Transactions};
use crate::state::StateName;
use crate::state::descriptor::Registered;
use crate::state::tests::support::Hold;
use crate::test_util::TEST_RUNTIME;
use crate::timers::datetime::CompactDateTime;
use crate::timers::duration::CompactDuration;
use crate::timers::{TimerType, Trigger};
use crate::tracing::init_test_logging;
use bytes::Bytes;
use color_eyre::eyre::{Result, bail, ensure, eyre};
use crossbeam_utils::CachePadded;
use serde_json::{Value, json};
use std::future::{Future, ready};
use std::num::NonZeroU16;
use std::ops::RangeFrom;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::time::Duration;
use tokio::spawn;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::timeout;
use uuid::Uuid;

/// The topic of the held record.
const TOPIC: &str = "effects";

/// The key of the event, of its state, and of its record.
const KEY: &str = "test-key";

/// The payload tag of the held record. The model outbox sends it as the
/// payload.
const TAG: u8 = 9;

/// The event of the dispatch.
pub(super) const EVENT: u128 = 7;

/// The recovery window of the coordinator, in seconds.
const WINDOW: u32 = 600;

/// The bytes of the deadline in a saved decision: after the format byte and
/// the 16-byte batch id.
const DEADLINE: RangeFrom<usize> = 17..;

/// The time that a test gives a retry to start while an abort waits.
const RETRY_WINDOW: Duration = Duration::from_millis(200);

/// The delivery delay of the late broker. It is longer than the one-second
/// resolution of the deadline.
const DELAY: Duration = Duration::from_secs(2);

/// The handler. Each call changes both collections and sends one record. A
/// call that schedules also holds one application timer.
#[derive(Clone)]
struct Writer {
    calls: Arc<watch::Sender<usize>>,
    schedules: bool,
}

/// One dispatch of [`Writer`] over a fresh fixture, decision store and
/// source offset.
pub(super) struct Dispatch {
    pub(super) fixture: Fixture,
    pub(super) broker: Broker,
    pub(super) decisions: MemoryDecisionStore,
    pub(super) segment: SegmentKey,
    pub(super) tracker: OffsetTracker,
    pub(super) calls: watch::Receiver<usize>,
    pub(super) handle: JoinHandle<()>,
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
        self.calls.send_modify(|calls| *calls += 1);
        let ledger = context.state(Registered::new(ledger())).map_err(failed)?;
        ledger.set(json!(1_i32)).await.map_err(failed)?;
        let index = context.state(Registered::new(index())).map_err(failed)?;
        index.set("event", json!(1_i32)).await.map_err(failed)?;
        context
            .send(TOPIC.into(), KEY, json!({ "tag": TAG }))
            .map_err(failed)?;
        if self.schedules {
            let time = CompactDateTime::from(1_000_u32);
            let schedule = context.schedule(time, TimerType::Application);
            schedule.await.map_err(failed)?;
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

impl Dispatch {
    /// Starts one message event over `broker`, in the fixture keyspace
    /// `name`. Each collection of `gated` parks its first promotion. When
    /// `fails` is set, the timer of the first attempt fails `Transient`
    /// after its send prepared, so retry runs the call again.
    pub(super) async fn start(
        name: &str,
        broker: Broker,
        gated: &[&str],
        fails: bool,
    ) -> Result<Self> {
        let fixture = Fixture::new(name)?;
        for name in gated {
            fixture.holds.promotion(&StateName::try_new(*name)?).arm(1);
        }
        let decisions = MemoryDecisionStore::default();
        let segment = SegmentKey::new(TOPIC.into(), 0, name);
        decisions.write(segment, Bytes::new()).await?;
        let coordinator = coordinator(&broker, &decisions, segment).await?;
        let session = fixture.session(KEY, EVENT, coordinator);
        let context = MockEventContext::new()
            .with_timer_failures(usize::from(fails), ErrorCategory::Transient)
            .with_session(session);

        let (calls, called) = watch::channel(0);
        let writer = Writer {
            calls: Arc::new(calls),
            schedules: fails,
        };
        let leaf = LeafHandler::with_tables(writer, (), Model::default(), FlushBudget::DEFAULT);
        let handler = retry(leaf)?;
        let tracker = OffsetTracker::new(
            TOPIC.into(),
            0,
            10,
            Duration::from_secs(60),
            Arc::new(CachePadded::new(AtomicUsize::new(0))),
        );
        let message = create_test_message()?.into_uncommitted(tracker.take(0).await?);
        let handle = spawn(async move {
            EventHandler::on_message(&handler, context, message, DemandType::Normal).await;
        });
        Ok(Self {
            fixture,
            broker,
            decisions,
            segment,
            tracker,
            calls: called,
            handle,
        })
    }

    /// The promotion gate of the collection `name`.
    pub(super) fn gate(&self, name: &str) -> Result<Arc<Hold>> {
        Ok(self.fixture.holds.promotion(&StateName::try_new(name)?))
    }

    /// Checks that no part of the event is visible at `moment`: the broker
    /// has no commit request and no visible record, the source and the dedup
    /// record are absent, and the committed state is `state`.
    async fn hidden(&self, state: &State, moment: &str) -> Result<()> {
        let broker = &self.broker;
        ensure!(
            broker.commits() == 0 && broker.visible().is_empty(),
            "{moment}, the broker has {} commit requests and shows {:?}",
            broker.commits(),
            broker.visible()
        );
        ensure!(
            self.tracker.watermark().is_none(),
            "{moment}, the source committed"
        );
        ensure!(
            !self.fixture.recorded(EVENT).await?,
            "{moment}, the event recorded"
        );
        let committed = self.fixture.committed(state.keys()).await?;
        ensure!(
            committed == *state,
            "{moment}, the committed state is {committed:?} and not {state:?}"
        );
        Ok(())
    }

    /// Checks the saved recovery deadline: it counts from `start`, a clock
    /// read before the dispatch, and not from the late delivery. The test
    /// reads the deadline from the raw row: the frozen format puts it after
    /// the format byte and the batch id.
    async fn deadline(&self, start: CompactDateTime) -> Result<()> {
        let row = self.decisions.read(self.segment).await?.unwrap_or_default();
        let Some(&seconds) = row.get(DEADLINE).and_then(|bytes| bytes.first_chunk()) else {
            bail!("no decision is saved while the promotions wait");
        };
        let saved = CompactDateTime::from(u32::from_be_bytes(seconds));
        let latest = start.add_duration(CompactDuration::new(WINDOW + 1))?;
        ensure!(
            saved <= latest,
            "the deadline {saved} is later than {latest}: the clock read followed the delivery"
        );
        Ok(())
    }

    /// Waits for the dispatch, and checks that the event published once:
    /// the broker shows the one record after one commit, the state is
    /// `state`, the event recorded, the batch retired, and the source
    /// committed.
    async fn published(self, state: &State) -> Result<()> {
        timeout(GUARD, self.handle)
            .await
            .map_err(|_| eyre!("the dispatch never finished"))??;
        let broker = &self.broker;
        let sent: Seen = (TOPIC.into(), KEY.into(), Some(Box::new([TAG])));
        ensure!(
            broker.visible() == [sent] && broker.commits() == 1,
            "the broker shows {:?} after {} commits, not the one record",
            broker.visible(),
            broker.commits()
        );
        ensure!(self.fixture.committed(state.keys()).await? == *state);
        ensure!(
            self.fixture.recorded(EVENT).await?,
            "the event has no dedup record"
        );
        let (_, pending) = DecisionWriter::open(self.decisions, self.segment).await?;
        ensure!(pending == Pending::Idle, "the batch did not retire");
        ensure!(
            self.tracker.shutdown().await == Some(0),
            "the source did not commit"
        );
        Ok(())
    }
}

/// A real handler call publishes its record only after both promotions of
/// its stage. While either gate holds, the broker has no commit request and
/// no visible record, and the source stays uncommitted. After both gates
/// release, the broker shows exactly the one record.
///
/// The broker delivers the record late. The saved recovery deadline still
/// counts from before the enqueue.
#[test]
fn a_held_send_publishes_after_both_promotions() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        let start = CompactDateTime::now()?;
        let broker = Broker::delayed(DELAY);
        let dispatch = Dispatch::start("tx_publish", broker, &[LEDGER, INDEX], false).await?;
        let (first, second) = (dispatch.gate(LEDGER)?, dispatch.gate(INDEX)?);
        for gate in [&first, &second] {
            timeout(GUARD, gate.entered())
                .await
                .map_err(|_| eyre!("a promotion never reached its gate"))?;
        }

        let after = expect([&call()]);
        let before: State = after.keys().map(|field| (field.clone(), None)).collect();
        dispatch.hidden(&before, "while both gates hold").await?;
        dispatch.deadline(start).await?;

        let landed = dispatch.fixture.holds.commit_provisional();
        landed.arm(1);
        first.release();
        timeout(GUARD, landed.entered())
            .await
            .map_err(|_| eyre!("the first promotion never landed"))?;
        landed.release();
        dispatch.hidden(&after, "while one gate holds").await?;

        second.release();
        dispatch.published(&after).await
    })
}

/// A failed attempt with a prepared transaction aborts it before retry runs
/// the handler again. The broker holds the abort, and the handler does not
/// run again while it waits. After the abort ends, the second attempt
/// publishes its record once.
///
/// The test waits [`RETRY_WINDOW`] for a second call while the abort waits.
/// The window gives a retry that skips the abort time to start. A correct
/// run never starts the call, so the window never decides its result.
#[test]
fn a_retry_waits_for_the_abort_of_its_transaction() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        let broker = Broker::default();
        let held = broker.hold_aborts().await;
        let dispatch = Dispatch::start("tx_publish_retry", broker.clone(), &[], true).await?;
        timeout(GUARD, broker.aborting())
            .await
            .map_err(|_| eyre!("the failed attempt never aborted its transaction"))?;

        let mut called = dispatch.calls.clone();
        let retried = timeout(RETRY_WINDOW, called.wait_for(|calls| *calls > 1))
            .await
            .is_ok();
        let after = expect([&call()]);
        let before: State = after.keys().map(|field| (field.clone(), None)).collect();
        let hidden = dispatch.hidden(&before, "while the abort waits").await;
        drop(held);
        ensure!(
            !retried,
            "the handler ran again before the abort of its transaction ended"
        );
        hidden?;

        dispatch.published(&after).await?;
        let calls = *called.borrow();
        ensure!(
            calls == 2 && broker.aborts() == 1,
            "the handler ran {calls} times, and the broker aborted {} times",
            broker.aborts()
        );
        Ok(())
    })
}

/// The state change of one handler call.
pub(super) fn call() -> Call {
    Call {
        key: KEY.to_owned(),
        ops: vec![
            Op::Ledger(json!(1_i32)),
            Op::Index("event".to_owned(), json!(1_i32)),
        ],
    }
}

/// A coordinator over `broker` that saves its decisions in the idle row
/// `segment` of `decisions`.
async fn coordinator(
    broker: &Broker,
    decisions: &MemoryDecisionStore,
    segment: SegmentKey,
) -> Result<Coordinator<Broker, Owner, MemoryDecisionStore>> {
    let config = TransactionConfiguration {
        max_concurrent_transactions: NonZeroU16::MIN,
        timeout: Duration::from_secs(10),
        capacity: CLIENT,
    };
    let transactions = Arc::new(Transactions::new(broker.clone(), config)?);
    let destination = Destination {
        name: TOPIC.into(),
        id: TopicId::from(Uuid::new_v4()),
    };
    let (writer, pending) = DecisionWriter::open(decisions.clone(), segment).await?;
    ensure!(pending == Pending::Idle, "the segment row is not idle");
    Ok(Coordinator::new(
        transactions,
        Owner,
        writer,
        segment,
        Arc::from([destination]),
        Arc::from("v1"),
        CompactDuration::new(WINDOW),
    ))
}

/// Maps a failure of the handler call to a permanent test error.
fn failed<E>(_: E) -> TestError {
    TestError(ErrorCategory::Permanent)
}
