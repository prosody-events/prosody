//! The held send of a real handler stays hidden until every promotion of its
//! stage finishes.
//!
//! One handler call sets the ledger and an index entry, and sends one record.
//! The leaf handler and the settle boundary run it over the transactional
//! coordinator. A gate parks the promotion of each collection. The test reads
//! the broker, the committed state, the dedup record, and the source offset
//! at each step. It shares no step with the coordinator.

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
use crate::test_util::TEST_RUNTIME;
use crate::timers::Trigger;
use crate::timers::datetime::CompactDateTime;
use crate::timers::duration::CompactDuration;
use crate::tracing::init_test_logging;
use bytes::Bytes;
use color_eyre::eyre::{Result, bail, ensure, eyre};
use crossbeam_utils::CachePadded;
use serde_json::{Value, json};
use std::num::NonZeroU16;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::time::Duration;
use tokio::spawn;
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
const EVENT: u128 = 7;

/// The recovery window of the coordinator, in seconds.
const WINDOW: u32 = 600;

/// The delivery delay of the broker. It is longer than the one-second
/// resolution of the deadline.
const DELAY: Duration = Duration::from_secs(2);

/// The handler: one call that changes both collections and sends a record.
#[derive(Clone)]
struct Writer;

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
        let ledger = context.state(Registered::new(ledger())).map_err(failed)?;
        ledger.set(json!(1_i32)).await.map_err(failed)?;
        let index = context.state(Registered::new(index())).map_err(failed)?;
        index.set("event", json!(1_i32)).await.map_err(failed)?;
        context
            .send(TOPIC.into(), KEY, json!({ "tag": TAG }))
            .map_err(failed)
    }

    async fn on_excise<C>(
        &self,
        _context: C,
        _message: ConsumerMessage<()>,
        _demand_type: DemandType,
    ) -> Result<(), TestError>
    where
        C: EventContext<Payload = Value>,
    {
        Err(TestError(ErrorCategory::Permanent))
    }

    async fn on_timer<C>(
        &self,
        _context: C,
        _trigger: Trigger,
        _demand_type: DemandType,
    ) -> Result<(), TestError>
    where
        C: EventContext<Payload = Value>,
    {
        Err(TestError(ErrorCategory::Permanent))
    }

    async fn shutdown(self) {}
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
        let fixture = Fixture::new("tx_publish")?;
        let broker = Broker::delayed(DELAY);
        let decisions = MemoryDecisionStore::default();
        let segment = SegmentKey::new(TOPIC.into(), 0, "tx-publish");
        decisions.write(segment, Bytes::new()).await?;
        let coordinator = coordinator(&broker, &decisions, segment)?;

        let session = fixture.session(KEY, EVENT, coordinator);
        let context = MockEventContext::new().with_session(session);
        let handler = retry(LeafHandler::with_tables(
            Writer,
            (),
            Model::default(),
            FlushBudget::DEFAULT,
        ))?;
        let tracker = OffsetTracker::new(
            TOPIC.into(),
            0,
            10,
            Duration::from_secs(60),
            Arc::new(CachePadded::new(AtomicUsize::new(0))),
        );
        let message = create_test_message()?.into_uncommitted(tracker.take(0).await?);

        let first = fixture.holds.promotion(&StateName::try_new(LEDGER)?);
        let second = fixture.holds.promotion(&StateName::try_new(INDEX)?);
        first.arm(1);
        second.arm(1);
        let start = CompactDateTime::now()?;
        let dispatch = spawn(async move {
            EventHandler::on_message(&handler, context, message, DemandType::Normal).await;
        });
        for gate in [&first, &second] {
            timeout(GUARD, gate.entered())
                .await
                .map_err(|_| eyre!("a promotion never reached its gate"))?;
        }

        let event = Call {
            key: KEY.to_owned(),
            ops: vec![
                Op::Ledger(json!(1_i32)),
                Op::Index("event".to_owned(), json!(1_i32)),
            ],
        };
        let after = expect([&event]);
        let before: State = after.keys().map(|field| (field.clone(), None)).collect();
        hidden(
            &fixture,
            &broker,
            &tracker,
            &before,
            "while both gates hold",
        )
        .await?;
        deadline(&decisions, segment, start).await?;

        let landed = fixture.holds.commit_provisional();
        landed.arm(1);
        first.release();
        timeout(GUARD, landed.entered())
            .await
            .map_err(|_| eyre!("the first promotion never landed"))?;
        landed.release();
        hidden(&fixture, &broker, &tracker, &after, "while one gate holds").await?;

        second.release();
        timeout(GUARD, dispatch)
            .await
            .map_err(|_| eyre!("the dispatch never finished"))??;
        let sent: Seen = (TOPIC.into(), KEY.into(), Some(Box::new([TAG])));
        ensure!(
            broker.visible() == [sent] && broker.commits() == 1,
            "the broker shows {:?} after {} commits, not the one record",
            broker.visible(),
            broker.commits()
        );
        ensure!(fixture.committed(after.keys()).await? == after);
        ensure!(
            fixture.recorded(EVENT).await?,
            "the event has no dedup record"
        );
        let (_, pending) = DecisionWriter::open(decisions, segment).await?;
        ensure!(pending == Pending::Idle, "the batch did not retire");
        ensure!(
            tracker.shutdown().await == Some(0),
            "the source did not commit"
        );
        Ok(())
    })
}

/// A coordinator over `broker` that saves its decisions in `decisions`.
fn coordinator(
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
    Ok(Coordinator::new(
        transactions,
        Owner,
        decisions.clone(),
        segment,
        Arc::from([destination]),
        Arc::from("v1"),
        CompactDuration::new(WINDOW),
    ))
}

/// Checks that no part of the event is visible at `moment`: the broker has
/// no commit request and no visible record, the source and the dedup record
/// are absent, and the committed state is `state`.
async fn hidden(
    fixture: &Fixture,
    broker: &Broker,
    tracker: &OffsetTracker,
    state: &State,
    moment: &str,
) -> Result<()> {
    ensure!(
        broker.commits() == 0 && broker.visible().is_empty(),
        "{moment}, the broker has {} commit requests and shows {:?}",
        broker.commits(),
        broker.visible()
    );
    ensure!(
        tracker.watermark().is_none(),
        "{moment}, the source committed"
    );
    ensure!(
        !fixture.recorded(EVENT).await?,
        "{moment}, the event recorded"
    );
    let committed = fixture.committed(state.keys()).await?;
    ensure!(
        committed == *state,
        "{moment}, the committed state is {committed:?} and not {state:?}"
    );
    Ok(())
}

/// Checks the saved recovery deadline: it counts from before the late
/// delivery. `start` is a clock read before the dispatch.
async fn deadline(
    decisions: &MemoryDecisionStore,
    segment: SegmentKey,
    start: CompactDateTime,
) -> Result<()> {
    let (_, pending) = DecisionWriter::open(decisions.clone(), segment).await?;
    let Pending::Decided(decision) = pending else {
        bail!("no decision is saved while the promotions wait");
    };
    let latest = start.add_duration(CompactDuration::new(WINDOW + 1))?;
    ensure!(
        decision.deadline <= latest,
        "the deadline {} is later than {latest}: the clock read followed the delivery",
        decision.deadline
    );
    Ok(())
}

/// Maps a failure of the handler call to a permanent test error.
fn failed<E>(_: E) -> TestError {
    TestError(ErrorCategory::Permanent)
}
