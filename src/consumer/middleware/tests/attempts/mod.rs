//! Each attempt stages its own changes, and the event settles exactly one
//! attempt.
//!
//! The stack is retry, then a layer that can change the leaf result, then the
//! leaf adapter. Each attempt writes its number to two collections, or writes
//! nothing. The state at rest must equal a model with one attempt per event.

use super::*;
use crate::batch::{AttemptError, Flushed};
use crate::codec::JsonCodec;
use crate::consumer::middleware::deduplication::{DeduplicationStore, MemoryDeduplicationStore};
use crate::consumer::middleware::retry::RetryHandler;
use crate::consumer::middleware::tests::test_support::faults::retry;
use crate::consumer::middleware::tests::test_support::{
    RecordingTimer, ScriptedHandler, committed_json_value, create_test_trigger, recording_session,
};
use crate::consumer::partition::ShutdownPhase;
use crate::loader::MemoryLoader;
use crate::state::descriptor::{Registered, value_state};
use crate::state::manager::{PartitionStateManager, test_manager};
use crate::state::memory::{MemoryCellStore, MemoryCells};
use crate::state::registry::{CollectionDef, CollectionDefRegistry};
use crate::state::session::TerminationWatch;
use crate::state::session::sealed::StateLifecycle;
use crate::state::store::CellStore;
use crate::state::tests::cell_suite::{FailingCellStore, Poison, value_cell};
use crate::state::{
    CollectionId, CollectionRef, EventRef, StateKey, StateName, StateType, TimerEventRef,
};
use crate::timers::test_support::setup_timer_manager;
use bytes::Bytes;
use color_eyre::eyre::{Result, ensure};
use quickcheck::QuickCheck;
use script::{After, Expect, Fault, Kind, Script};
use serde_json::{Value, json};
use tokio::runtime::Builder;
use tokio::sync::watch;
use uuid::Uuid;

mod script;

/// The collections that each attempt writes.
const NAMES: [&str; 2] = ["cart", "wishlist"];

/// The leaf: writes the attempt number to each collection when its step
/// writes, starts shutdown on its scripted attempt, and returns its scripted
/// result.
#[derive(Clone)]
struct Scripted {
    script: Arc<Script>,
    calls: Arc<AtomicUsize>,
    partition: MockEventContext,
    session: Arc<watch::Sender<ShutdownPhase>>,
}

impl Scripted {
    async fn run<C: EventContext<Payload = Value>>(&self, context: C) -> Result<(), TestError> {
        let attempt = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
        let step = self.script.step(attempt);
        let names: &[&str] = if step.writes { &NAMES } else { &[] };
        for name in names {
            context
                .state(Registered::new(value_state::<JsonCodec>(name)))
                .map_err(|_| TestError(ErrorCategory::Terminal, "bind"))?
                .set(json!(attempt))
                .await
                .map_err(|_| TestError(ErrorCategory::Terminal, "set"))?;
        }
        if self.script.stop == Some(attempt) {
            self.partition.request_shutdown();
            self.session.send_replace(ShutdownPhase::Cancelling);
        }
        match step.leaf {
            Some(category) => Err(TestError(category, "leaf")),
            None => Ok(()),
        }
    }
}

impl FallibleHandler for Scripted {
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
        self.run(context).await
    }

    async fn on_excise<C>(
        &self,
        context: C,
        _message: ConsumerMessage<()>,
        _demand_type: DemandType,
    ) -> Result<(), TestError>
    where
        C: EventContext<Payload = Value>,
    {
        self.run(context).await
    }

    async fn on_timer<C>(
        &self,
        context: C,
        _trigger: Trigger,
        _demand_type: DemandType,
    ) -> Result<(), TestError>
    where
        C: EventContext<Payload = Value>,
    {
        self.run(context).await
    }

    async fn shutdown(self) {}
}

/// Changes a leaf success into a failure or a bypass, as its script says.
#[derive(Clone)]
struct AfterLeaf {
    inner: LeafHandler<Scripted>,
    script: Arc<Script>,
    calls: Arc<AtomicUsize>,
}

impl AfterLeaf {
    fn apply<O, P, F>(
        &self,
        result: Result<Flushed<O, P>, AttemptError<TestError, O, F>>,
    ) -> Result<bool, TestError> {
        result.map_err(|error| match error {
            AttemptError::Handler(error) => error,
            AttemptError::Phase { failure, .. } => TestError(failure.classify_error(), "phase"),
        })?;
        match self.script.step(self.calls.load(Ordering::SeqCst)).after {
            After::Keep => Ok(true),
            After::Fail(category) => Err(TestError(category, "after")),
            After::Bypass => Ok(false),
        }
    }
}

impl FallibleHandler for AfterLeaf {
    type Error = TestError;
    /// `false` is a bypass.
    type Output = bool;
    type Payload = Value;

    async fn on_message<C>(
        &self,
        context: C,
        message: ConsumerMessage<Value>,
        demand_type: DemandType,
    ) -> Result<bool, TestError>
    where
        C: EventContext<Payload = Value>,
    {
        self.apply(self.inner.on_message(context, message, demand_type).await)
    }

    async fn on_excise<C>(
        &self,
        context: C,
        message: ConsumerMessage<()>,
        demand_type: DemandType,
    ) -> Result<bool, TestError>
    where
        C: EventContext<Payload = Value>,
    {
        self.apply(self.inner.on_excise(context, message, demand_type).await)
    }

    async fn on_timer<C>(
        &self,
        context: C,
        trigger: Trigger,
        demand_type: DemandType,
    ) -> Result<bool, TestError>
    where
        C: EventContext<Payload = Value>,
    {
        self.apply(self.inner.on_timer(context, trigger, demand_type).await)
    }

    async fn shutdown(self) {}
}

impl SettlementHandler for AfterLeaf {
    fn settlement(result: Result<&bool, &TestError>) -> Settlement {
        match result {
            Ok(false) => Settlement::Bypassed,
            Ok(true) | Err(_) => LeafHandler::<Scripted>::settlement(Ok(&Flushed::new((), ()))),
        }
    }
}

/// The settled state matches the one-attempt model for every event kind.
/// Retry, bypass, permanent and terminal results, attempts that write
/// nothing, store faults, and shutdown all leave no stage result and no
/// residue. Each case runs on its
/// own paused runtime, so each one-second retry delay costs nothing.
#[test]
fn prop_attempt_stage_equivalence() {
    fn property(script: Script) -> Result<bool> {
        Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()?
            .block_on(run(script))?;
        Ok(true)
    }
    QuickCheck::new().quickcheck(property as fn(Script) -> Result<bool>);
}

async fn run(script: Script) -> Result<()> {
    let raw = MemoryCellStore::new(MemoryCells::new());
    let cell = FailingCellStore::with_handle(raw.clone(), Arc::default());
    let dedup = MemoryDeduplicationStore::new();
    let mut registry = CollectionDefRegistry::default();
    for name in NAMES {
        registry.register(&value_state::<JsonCodec>(name), CollectionDef::new(None))?;
    }
    let key = StateKey::new(Uuid::new_v4(), Arc::from("user-1"));
    let ids = seed_base(&raw, &key).await?;
    let manager = test_manager(
        cell.clone(),
        dedup.clone(),
        Arc::new(registry),
        key.segment_id,
        (),
        MemoryLoader::<Value>::new(),
    );
    let cart = StateName::try_new(NAMES[0])?;
    cell.set_poison(script.fault.map(|fault| {
        let (poison, count) = match fault {
            Fault::Stage(category, count) => (Poison::WriteProvisional(cart, category), count),
            Fault::Promote(category, count) => (Poison::Collection(cart, category), count),
        };
        Poison::Limited(Box::new(poison), count)
    }));

    let id = Uuid::new_v4();
    let event = match script.kind {
        Kind::Message | Kind::Excise => EventRef::Message { dedup_id: id },
        Kind::Timer => EventRef::Timer(TimerEventRef::new(
            TimerType::Application,
            CompactDateTime::from(1000_u32),
            0,
        )),
    };
    let (_cancel, cancel) = watch::channel(false);
    let (stop, stopped) = watch::channel(ShutdownPhase::default());
    let scope = manager.session(
        key.key.clone(),
        event,
        TerminationWatch::new(stopped, cancel),
    );
    let partition = MockEventContext::new();
    let context = partition.clone().with_session(scope.handle());
    let calls = Arc::new(AtomicUsize::new(0));
    let script = Arc::new(script);
    let leaf = Scripted {
        script: script.clone(),
        calls: calls.clone(),
        partition,
        session: Arc::new(stop),
    };
    let handler = retry(AfterLeaf {
        inner: LeafHandler::new(leaf),
        script: script.clone(),
        calls,
    })?;

    let committed = dispatch(&handler, context, script.kind).await?;
    let expect = script.expect();
    ensure!(
        committed != matches!(expect, Expect::Abort),
        "the source committed {committed}, expected {expect:?}"
    );
    let session = scope.handle();
    let permit = session.close_gate().await;
    ensure!(
        session.take_stage(&permit).is_none(),
        "a stage result survived the event"
    );
    drop(permit);

    cell.set_poison(None);
    if !committed {
        let (_stream, timers, shutdown) = setup_timer_manager().await?;
        manager
            .admit(key.key.clone(), &timers, &shutdown.subscribe())
            .await;
        shutdown.send_replace(ShutdownPhase::Cancelling);
    }
    let (value, recorded) = match expect {
        Expect::Commit { value, dedup } => (value, dedup),
        Expect::Abort => (0, false),
    };
    ensure!(
        dedup.exists(id).await? == recorded,
        "the dedup record differs from {expect:?}"
    );
    for (name, id) in NAMES.iter().zip(&ids) {
        ensure!(
            committed_json_value(&raw, key.clone(), name).await? == Some(json!(value)),
            "{name} differs from {expect:?}"
        );
        ensure!(raw.marker_state(id).await?.staged.is_none());
    }
    Ok(())
}

/// Commits the base value 0 in each collection. Returns the collection ids.
async fn seed_base(raw: &MemoryCellStore, key: &StateKey) -> Result<Vec<CollectionId>> {
    let mut ids = Vec::with_capacity(NAMES.len());
    for name in NAMES {
        let id = CollectionId::new(
            key.clone(),
            StateType::Application,
            StateName::try_new(name)?,
        );
        let base = Bytes::from(serde_json::to_vec(&json!(0_u8))?);
        raw.write_resolved(
            &CollectionRef::new(id.clone(), None),
            &[(value_cell(), Some(base))],
            &[],
        )
        .await?;
        ids.push(id);
    }
    Ok(ids)
}

/// Dispatches one event of `kind` through `handler`. Returns whether the
/// source committed.
async fn dispatch<C>(handler: &RetryHandler<AfterLeaf>, context: C, kind: Kind) -> Result<bool>
where
    C: EventContext<Payload = Value>,
{
    match kind {
        Kind::Message => {
            let tracker = make_offset_tracker();
            let message = create_test_message()?.into_uncommitted(tracker.take(0).await?);
            EventHandler::on_message(handler, context, message, DemandType::Normal).await;
            Ok(tracker.shutdown().await == Some(0))
        }
        Kind::Excise => {
            let tracker = make_offset_tracker();
            let message = create_test_message_from(ConsumerMessageValue {
                payload: (),
                ..Default::default()
            })?
            .into_uncommitted(tracker.take(0).await?);
            EventHandler::on_excise(handler, context, message, DemandType::Normal).await;
            Ok(tracker.shutdown().await == Some(0))
        }
        Kind::Timer => {
            let (timer, committed, aborted) = RecordingTimer::new(create_test_trigger());
            EventHandler::on_timer(handler, context, timer, DemandType::Normal).await;
            let committed = committed.load(Ordering::SeqCst);
            ensure!(committed + aborted.load(Ordering::SeqCst) == 1);
            Ok(committed == 1)
        }
    }
}

/// Settle abandons a final success that has no stage result, because the
/// leaf stages each successful attempt.
#[tokio::test]
async fn final_success_without_a_stage_abandons() -> Result<()> {
    let mut registry = CollectionDefRegistry::default();
    registry.register(&test_support::cart(), CollectionDef::new(None))?;
    let key = StateKey::new(Uuid::new_v4(), Arc::from("user-1"));
    let event = EventRef::Message {
        dedup_id: Uuid::new_v4(),
    };
    let (session, cells, _dirty, recorded) = recording_session(registry, key.clone(), event);
    let context = MockEventContext::new().with_session(session);
    context
        .state(Registered::new(test_support::cart()))?
        .set(json!(1_u8))
        .await?;

    let (guard, committed, aborted) = RecordingGuard::new();
    let handler = LeafHandler::new(ScriptedHandler::success());
    settle(&handler, context, guard, Ok(Flushed::new((), ()))).await;

    ensure!(aborted.load(Ordering::SeqCst) == 1);
    ensure!(committed.load(Ordering::SeqCst) == 0);
    ensure!(
        recorded.lock().is_empty(),
        "an abandoned event recorded dedup"
    );
    ensure!(committed_json_value(&cells, key, "cart").await?.is_none());
    Ok(())
}
