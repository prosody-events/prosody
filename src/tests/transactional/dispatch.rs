//! One message event of a real handler, dispatched through retry, the leaf
//! handler and the settle boundary over the transactional coordinator.
//!
//! The handler changes keyed state and holds its sends. The harness reads the
//! broker, the committed state, the dedup record, the segment row and the
//! source offset. It shares no step with the coordinator.

use super::broker::{Broker, Seen, client, coordinator};
use super::fixture::{Fixture, GUARD, Store};
use super::handler::{Input, Keys, Writer};
use super::oracle::{Call, Op, State};
use super::probes::{Decisions, Seen as Observed, Watched};
use crate::batch::tests::held::model::Model;
use crate::consumer::message::ConsumerMessageValue;
use crate::consumer::middleware::LeafHandler;
use crate::consumer::middleware::tests::test_support::faults::retry;
use crate::consumer::middleware::tests::test_support::{
    MockEventContext, create_test_message, create_test_message_from,
};
use crate::consumer::partition::Assignment;
use crate::consumer::partition::offsets::OffsetTracker;
use crate::consumer::startup::FlushBudget;
use crate::consumer::{DemandType, EventHandler};
use crate::coordinator::Coordinator;
use crate::decision::SegmentKey;
use crate::decision::limits::Limits;
use crate::decision::store::{DecisionStore, DecisionWriter, Pending};
use crate::error::ErrorCategory;
use crate::loader::MemoryLoader;
use crate::producer::transaction::Transactions;
use crate::state::StateName;
use crate::state::manager::EventStateScope;
use crate::state::tests::support::{Hold, MemoryDeduplicationStore, SessionOver};
use bytes::Bytes;
use color_eyre::eyre::{Result, bail, ensure, eyre};
use crossbeam_utils::CachePadded;
use serde_json::{Value, json};
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::time::Duration;
use tokio::spawn;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::timeout;
use uuid::Uuid;

/// The topic of the held records.
pub(super) const TOPIC: &str = "effects";

/// The key of the event, of its state, and of its records.
pub(super) const KEY: &str = "test-key";

/// The payload tag of each held record. The model outbox sends it as the
/// payload.
pub(super) const TAG: u8 = 9;

/// The event of the dispatch.
pub(super) const EVENT: u128 = 7;

/// The coordinator of the dispatch.
pub(super) type Tx = Watched<Coordinator<Broker, Assignment, Decisions>>;

type Session = SessionOver<Store, MemoryDeduplicationStore, MemoryLoader<Value>, Tx>;

/// What one dispatch does.
pub(super) struct Setup<'a> {
    /// The fjall keyspace of the fixture.
    pub(super) name: &'a str,
    pub(super) partition: i32,
    pub(super) broker: Broker,
    /// The collections whose first promotion parks at a gate.
    pub(super) gated: &'a [&'a str],
    /// The first stage writes that park at the stage gate of the fixture.
    pub(super) parked_stages: usize,
    /// The first joins that park at the join gate of the coordinator.
    pub(super) parked_joins: usize,
    /// A call that commits before the event, as event 1.
    pub(super) seed: Option<Call>,
    /// The state changes of the call.
    pub(super) ops: Vec<Op>,
    /// The count of the records that the call sends.
    pub(super) sends: usize,
    /// Whether the call also sends a tombstone.
    pub(super) tombstone: bool,
    /// The kind of the event.
    pub(super) input: Input,
    /// The category of a timer failure of the first attempt. The call then
    /// schedules a timer after its sends.
    pub(super) timer: Option<ErrorCategory>,
    /// Whether the call gives its event to recovery and fails `Transient`.
    pub(super) gives_up: bool,
    /// Stop waiting for the commit when it reaches this collection.
    pub(super) detach_commit: Option<StateName>,
    /// A collection whose stage the store rejects as `Permanent`.
    pub(super) rejects: Option<&'a str>,
    /// Whether the store loses the acknowledgment of each decision, and
    /// the client loses the partition at that write.
    pub(super) loses: bool,
    /// The limits of the client.
    pub(super) limits: Limits,
    /// The client of another partition to share, or `None` for a new client
    /// with one producer and the capacity of `limits`.
    pub(super) client: Option<Arc<Transactions<Broker>>>,
    /// The key of the state and of the records.
    pub(super) key: String,
    /// The keys of the records.
    pub(super) keys: Keys,
}

/// One dispatch of [`Writer`] over a fresh fixture, decision store and
/// source offset.
pub(super) struct Dispatch {
    pub(super) fixture: Fixture,
    pub(super) broker: Broker,
    pub(super) decisions: Decisions,
    pub(super) segment: SegmentKey,
    limits: Limits,
    pub(super) tracker: OffsetTracker,
    pub(super) calls: watch::Receiver<usize>,
    pub(super) seen: Arc<Observed>,
    pub(super) writer: Writer,
    /// The outbox of ordinary sends. A transactional call sends nothing
    /// here.
    pub(super) outbox: Model,
    pub(super) coordinator: Tx,
    /// The owner of the partition, which a test can revoke.
    pub(super) owner: Assignment,
    pub(super) handle: JoinHandle<()>,
    /// A clone of the session that outlives the dispatch.
    pub(super) session: Session,
}

impl<'a> Setup<'a> {
    /// One call over `broker` that sets both collections and sends one
    /// record.
    pub(super) fn new(name: &'a str, broker: Broker) -> Self {
        Self {
            name,
            partition: 0,
            broker,
            gated: &[],
            parked_stages: 0,
            parked_joins: 0,
            seed: None,
            ops: vec![
                Op::Ledger(json!(1_i32)),
                Op::Index("event".to_owned(), json!(1_i32)),
            ],
            sends: 1,
            tombstone: false,
            input: Input::Message,
            timer: None,
            gives_up: false,
            detach_commit: None,
            rejects: None,
            loses: false,
            limits: Limits::DEFAULT,
            client: None,
            key: KEY.to_owned(),
            keys: Keys::State,
        }
    }

    /// The call of the event, for the oracle.
    pub(super) fn call(&self) -> Call {
        Call {
            key: self.key.clone(),
            ops: self.ops.clone(),
        }
    }
}

impl Dispatch {
    /// Starts the message event [`EVENT`] that `setup` describes.
    pub(super) async fn start(setup: Setup<'_>) -> Result<Self> {
        let fixture = Fixture::new(setup.name)?;
        if let Some(seed) = &setup.seed {
            fixture.commit(seed, 1).await?;
        }
        if let Some(name) = setup.rejects {
            fixture.reject_stages(name)?;
        }
        for name in setup.gated {
            fixture.holds.promotion(&StateName::try_new(*name)?).arm(1);
        }
        fixture.holds.stage().arm(setup.parked_stages);
        let owner = Assignment::default();
        let decisions = Decisions::new(owner.clone());
        let segment = SegmentKey::new(TOPIC.into(), setup.partition, setup.name);
        decisions.write(segment, Bytes::new()).await?;
        let transactions = match setup.client {
            Some(transactions) => transactions,
            None => client(&setup.broker, setup.limits)?,
        };
        let coordinator = Watched::new(
            coordinator(
                transactions,
                owner.clone(),
                decisions.clone(),
                segment,
                setup.limits,
            )
            .await?,
        );
        coordinator.inner().parked().arm(setup.parked_joins);
        if setup.loses {
            decisions.lose_decisions();
        }
        let seen = coordinator.seen();
        seen.witness(fixture.dedup(), Uuid::from_u128(EVENT));

        let (calls, called) = watch::channel(0);
        let writer = Writer {
            key: Arc::from(setup.key),
            keys: setup.keys,
            calls: Arc::new(calls),
            ops: setup.ops.into(),
            sends: setup.sends,
            tombstone: setup.tombstone,
            input: setup.input,
            schedules: setup.timer.is_some(),
            gives_up: setup.gives_up,
            detach_commit: setup
                .detach_commit
                .map(|name| fixture.holds.promotion(&name)),
            hooks: Arc::default(),
        };
        let tracker = OffsetTracker::new(
            TOPIC.into(),
            setup.partition,
            10,
            Duration::from_secs(60),
            Arc::new(CachePadded::new(AtomicUsize::new(0))),
            owner.clone(),
        );
        let failures = setup.timer.map(|category| (1, category));
        let outbox = Model::default();
        let (handle, session) = dispatch(
            &fixture,
            &coordinator,
            &tracker,
            writer.clone(),
            &outbox,
            EVENT,
            failures,
        )
        .await?;
        Ok(Self {
            fixture,
            broker: setup.broker,
            decisions,
            segment,
            limits: setup.limits,
            tracker,
            calls: called,
            seen,
            writer,
            outbox,
            coordinator,
            owner,
            handle,
            session,
        })
    }

    /// Dispatches event `event` at offset 1 over the same coordinator, with
    /// the same handler.
    pub(super) async fn again(&self, event: u128) -> Result<JoinHandle<()>> {
        let writer = self.writer.clone();
        dispatch(
            &self.fixture,
            &self.coordinator,
            &self.tracker,
            writer,
            &self.outbox,
            event,
            None,
        )
        .await
        .map(|(handle, _)| handle)
    }

    /// Dispatches event `event` of another key, `key`, over the same
    /// coordinator. Its handler makes the same call and counts its own
    /// calls, which the receiver shows. `failure` fails the timer call of
    /// its first attempt.
    pub(super) async fn other(
        &self,
        key: &str,
        event: u128,
        failure: Option<ErrorCategory>,
    ) -> Result<(JoinHandle<()>, watch::Receiver<usize>)> {
        let ops = self.writer.ops.clone();
        self.member(key, ops, event, failure).await
    }

    /// Dispatches event `event` of another key, `key`, as [`Self::other`]
    /// does, with the state changes `ops`.
    pub(super) async fn member(
        &self,
        key: &str,
        ops: Arc<[Op]>,
        event: u128,
        failure: Option<ErrorCategory>,
    ) -> Result<(JoinHandle<()>, watch::Receiver<usize>)> {
        let (calls, called) = watch::channel(0);
        let writer = Writer {
            key: Arc::from(key),
            calls: Arc::new(calls),
            ops,
            schedules: failure.is_some(),
            ..self.writer.clone()
        };
        let failures = failure.map(|category| (1, category));
        let (handle, _) = dispatch(
            &self.fixture,
            &self.coordinator,
            &self.tracker,
            writer,
            &self.outbox,
            event,
            failures,
        )
        .await?;
        Ok((handle, called))
    }

    /// Waits until `members` prepares joined a batch of the coordinator.
    pub(super) async fn placed(&self, members: usize) -> Result<()> {
        let placed = timeout(GUARD, self.coordinator.inner().placed(members)).await;
        ensure!(
            placed.is_ok_and(|changes| changes),
            "{members} prepares never joined a batch"
        );
        Ok(())
    }

    /// Waits until `count` prepares of the coordinator succeeded.
    pub(super) async fn prepared(&self, count: usize) -> Result<()> {
        let prepared = timeout(GUARD, self.seen.prepared(count)).await;
        ensure!(
            prepared.is_ok_and(|prepared| prepared),
            "{count} prepares never succeeded"
        );
        Ok(())
    }

    /// The promotion gate of the collection `name`.
    pub(super) fn gate(&self, name: &str) -> Result<Arc<Hold>> {
        Ok(self.fixture.holds.promotion(&StateName::try_new(name)?))
    }

    /// The pending work of the segment row.
    pub(super) async fn pending(&self) -> Result<Pending> {
        let (_, pending) =
            DecisionWriter::open(self.decisions.clone(), self.segment, self.limits).await?;
        Ok(pending)
    }

    /// Checks that no part of the event is visible at `moment`: the broker
    /// has no commit request and no visible record, the source and the dedup
    /// record are absent, and the committed state is `state`.
    pub(super) async fn hidden(&self, state: &State, moment: &str) -> Result<()> {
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

    /// The committed offset of the source, after the tracker applied every
    /// commit.
    pub(super) async fn source(self) -> Option<i64> {
        self.tracker.shutdown().await
    }

    /// Waits for the dispatch to end.
    pub(super) async fn finished(&mut self) -> Result<()> {
        timeout(GUARD, &mut self.handle)
            .await
            .map_err(|_| eyre!("the dispatch never finished"))??;
        Ok(())
    }

    /// Waits for the dispatch, and checks that the event published once:
    /// the broker shows `records` after one commit, or none without a
    /// record, and no early commit. The state is `state`, the event
    /// recorded, the batch retired, and the source committed.
    pub(super) async fn published(mut self, records: &[Seen], state: &State) -> Result<()> {
        self.finished().await?;
        let broker = &self.broker;
        let commits = usize::from(!records.is_empty());
        ensure!(
            broker.visible() == records
                && broker.commits() == commits
                && broker.early_commits() == 0,
            "the broker shows {:?} after {} commits, {} of them early, not {records:?}",
            broker.visible(),
            broker.commits(),
            broker.early_commits()
        );
        ensure!(self.fixture.committed(state.keys()).await? == *state);
        ensure!(
            self.fixture.recorded(EVENT).await?,
            "the event has no dedup record"
        );
        ensure!(
            self.pending().await? == Pending::Idle,
            "the batch did not retire"
        );
        ensure!(
            self.tracker.shutdown().await == Some(0),
            "the source did not commit"
        );
        Ok(())
    }

    /// Waits for the dispatch, and checks that it abandoned the event after
    /// one handler call: no record is visible, the source is uncommitted,
    /// and the segment row holds the decision for recovery.
    pub(super) async fn abandoned(&mut self) -> Result<()> {
        self.finished().await?;
        let calls = *self.calls.borrow();
        ensure!(calls == 1, "the handler ran {calls} times after a decision");
        ensure!(
            self.broker.visible().is_empty(),
            "the broker shows {:?}",
            self.broker.visible()
        );
        ensure!(self.tracker.watermark().is_none(), "the source committed");
        let Pending::Decided(_) = self.pending().await? else {
            bail!("the segment row lost the decision");
        };
        Ok(())
    }
}

/// One record that the handler sends, as a reader sees it.
pub(super) fn sent() -> Seen {
    (TOPIC.into(), KEY.into(), Some(Box::new([TAG])))
}

/// Dispatches event `event` of `writer` over a new session of `coordinator`
/// at the next offset of `tracker`, as the input of `writer`. `failures`
/// fails the first timer calls.
async fn dispatch(
    fixture: &Fixture,
    coordinator: &Tx,
    tracker: &OffsetTracker,
    writer: Writer,
    outbox: &Model,
    event: u128,
    failures: Option<(usize, ErrorCategory)>,
) -> Result<(JoinHandle<()>, Session)> {
    let session = fixture.session(&writer.key, event, coordinator.clone());
    let scope = EventStateScope::new(session.clone());
    let input = writer.input;
    let (count, category) = failures.unwrap_or((0, ErrorCategory::Transient));
    let context = MockEventContext::new().with_timer_failures(count, category);
    let leaf = LeafHandler::with_tables(writer, (), outbox.clone(), FlushBudget::DEFAULT);
    let handler = retry(leaf)?;
    let offset = i64::try_from(event.saturating_sub(EVENT))?;
    let uncommitted = tracker.take(offset).await?;
    let handle = if input == Input::Excise {
        let value = ConsumerMessageValue {
            payload: (),
            ..ConsumerMessageValue::default()
        };
        let message = create_test_message_from(value)?.into_uncommitted(uncommitted);
        spawn(scope.run(move |session| async move {
            let context = context.with_session(session);
            EventHandler::on_excise(&handler, context, message, DemandType::Normal).await;
        }))
    } else {
        let message = create_test_message()?.into_uncommitted(uncommitted);
        spawn(scope.run(move |session| async move {
            let context = context.with_session(session);
            EventHandler::on_message(&handler, context, message, DemandType::Normal).await;
        }))
    };
    Ok((handle, session))
}
