//! Each attempt stages its own changes and flushes its batch object, and the
//! event settles exactly one attempt.
//!
//! The stack is retry, then a layer that can change the leaf result, then the
//! leaf handler. Each attempt writes its number to two collections, or writes
//! nothing, and can use one batch object. The state at rest and the ends of
//! the objects must equal a model with one attempt per event.

use super::*;
use crate::batch::tests::probe::{self, Call, Log, Make, PLAIN};
use crate::batch::{
    AttemptError, BatchAccessError, BatchSettings, Flushed, Handle, Tables, batch, register,
};
use crate::codec::JsonCodec;
use crate::consumer::middleware::deduplication::{DeduplicationStore, MemoryDeduplicationStore};
use crate::consumer::middleware::retry::RetryHandler;
use crate::consumer::middleware::tests::test_support::faults::retry;
use crate::consumer::middleware::tests::test_support::{
    RecordingTimer, ScriptedHandler, committed_json_value, create_test_trigger, paused,
    recording_session,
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
use after::AfterLeaf;
use bytes::Bytes;
use color_eyre::eyre::{Result, ensure};
use quickcheck::QuickCheck;
use script::{After, Expect, Fault, Kind, Model, Script};
use serde_json::{Value, json};
use tokio::sync::watch;
use uuid::Uuid;

mod after;
mod script;

/// The collections that each attempt writes.
const NAMES: [&str; 2] = ["cart", "wishlist"];

/// The leaf. It keeps its attempt in the object of the definition that its
/// work names. It writes the attempt number to each collection when its step
/// writes. It starts shutdown on its scripted attempt, and returns its
/// scripted result. Late work
/// cancels its attempt, and the next attempt clears the cancel as the
/// timeout layer does. Each hook records its attempt, its kind, and a batch
/// access from the hook.
#[derive(Clone)]
struct Scripted {
    script: Arc<Script>,
    calls: Arc<AtomicUsize>,
    partition: MockEventContext,
    session: Arc<watch::Sender<ShutdownPhase>>,
    /// The handles of a definition without a pre-flush, and of one with it.
    handles: (Handle<Make>, Handle<Make>),
    hooks: Arc<Mutex<Vec<Hook>>>,
}

/// One hook call: the attempt, whether it is `after_commit`, whether its
/// result is `Ok`, and the result of a batch access in the hook.
type Hook = (usize, bool, bool, Result<(), BatchAccessError>);

impl Scripted {
    async fn run<C: EventContext<Payload = Value>>(&self, context: C) -> Result<(), TestError> {
        let attempt = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
        context.uncancel();
        let step = self.script.step(attempt);
        if let Some(work) = step.work {
            let handle = if work.pre_flushes {
                &self.handles.1
            } else {
                &self.handles.0
            };
            context
                .batch(handle, |probe| probe.hold(attempt, work.fault))
                .map_err(|_| TestError(ErrorCategory::Terminal, "batch"))?;
            if work.fault.late {
                context.cancel();
            }
        }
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

    fn hook<C: EventContext>(&self, context: &C, commit: bool, ok: bool) {
        let access = context.batch(&self.handles.0, |_| ());
        let attempt = self.calls.load(Ordering::SeqCst);
        self.hooks.lock().push((attempt, commit, ok, access));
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

    async fn after_commit<C>(&self, context: C, result: Result<(), TestError>)
    where
        C: EventContext<Payload = Value>,
    {
        self.hook(&context, true, result.is_ok());
    }

    async fn after_abort<C>(&self, context: C, result: Result<(), TestError>)
    where
        C: EventContext<Payload = Value>,
    {
        self.hook(&context, false, result.is_ok());
    }

    async fn shutdown(self) {}
}

/// The settled state matches the one-attempt model for every event kind.
/// Retry, bypass, permanent and terminal results, attempts that write
/// nothing, store faults, and shutdown all leave no stage result and no
/// residue.
///
/// A failed step of a batch phase fails the attempt with its category, and a
/// rejected stage fails `Permanent` an attempt whose object has a pre-flush.
/// Each object of a failed attempt aborts unless it flushed. A step that
/// returns after the cancel signal fires fails `Transient`.
///
/// Only the object of the settled success reaches `post_flush`. A hook of an
/// attempt whose phases failed gets the handler's success in `after_abort`,
/// and a batch access from a hook fails `Terminated`.
///
/// Each case runs on its own paused runtime, so each one-second retry delay
/// costs nothing.
#[test]
fn prop_attempt_stage_equivalence() {
    QuickCheck::new().quickcheck((|script| paused(run(script))) as fn(Script) -> Result<()>);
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
    let script = Arc::new(script);
    let (log, hooks) = (Log::default(), Arc::default());
    let handler = stack(&script, partition, stop, &log, &hooks)?;

    let committed = Box::pin(dispatch(&handler, context, script.kind)).await?;
    let model = script.model();
    let expect = model.expect;
    ensure!(
        committed != matches!(expect, Expect::Abort),
        "the source committed {committed}, expected {expect:?}"
    );
    let session = scope.handle();
    let permit = session.close_state().await;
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
    check_objects(&model, &log, &hooks.lock())?;
    for (name, id) in NAMES.iter().zip(&ids) {
        ensure!(
            committed_json_value(&raw, key.clone(), name).await? == Some(json!(value)),
            "{name} differs from {expect:?}"
        );
        ensure!(raw.marker_state(id).await?.staged.is_none());
    }
    Ok(())
}

/// Builds the stack around the scripted leaf. Its batch objects log to
/// `log`, and its hooks log to `hooks`.
fn stack(
    script: &Arc<Script>,
    partition: MockEventContext,
    stop: watch::Sender<ShutdownPhase>,
    log: &Log,
    hooks: &Arc<Mutex<Vec<Hook>>>,
) -> Result<RetryHandler<AfterLeaf<impl Tables>>> {
    let calls = Arc::new(AtomicUsize::new(0));
    let make = |def, pre_flushes| {
        batch(Make::new(
            def,
            probe::Script {
                pre_flushes,
                ..PLAIN
            },
            log,
        ))
    };
    let definitions = (make(0, false), make(1, true));
    let settings = BatchSettings::without_groups(1);
    let (handles, tables, _mergers) = register(definitions, settings)?;
    let leaf = Scripted {
        script: script.clone(),
        calls: calls.clone(),
        partition,
        session: Arc::new(stop),
        handles,
        hooks: hooks.clone(),
    };
    retry(AfterLeaf {
        inner: LeafHandler::with_tables(leaf, tables, (), settings.flush_budget),
        script: script.clone(),
        calls,
    })
}

/// Compares the ends of the batch objects and the hooks with the model. A
/// batch access from a hook fails `Terminated`. Each attempt whose phases
/// failed gets one `after_abort` with the handler's success.
fn check_objects(model: &Model, log: &Log, hooks: &[Hook]) -> Result<()> {
    let ended = (log.count(Call::Abort), log.count(Call::PostFlush));
    let expected = (model.aborts, model.post_flushes);
    ensure!(
        ended == expected,
        "the objects ended {ended:?}, model {expected:?}"
    );
    ensure!(
        hooks
            .iter()
            .all(|hook| hook.3 == Err(BatchAccessError::Terminated)),
        "a hook reached a batch: {hooks:?}"
    );
    for &attempt in &model.phases {
        let calls: Vec<_> = hooks.iter().filter(|hook| hook.0 == attempt).collect();
        ensure!(
            calls == [&(attempt, false, true, Err(BatchAccessError::Terminated))],
            "attempt {attempt} hooks {calls:?}"
        );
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
async fn dispatch<C, T>(
    handler: &RetryHandler<AfterLeaf<T>>,
    context: C,
    kind: Kind,
) -> Result<bool>
where
    C: EventContext<Payload = Value>,
    T: Tables,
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
    settle(&handler, context, One(guard, Ok(Flushed::default()))).await;

    ensure!(aborted.load(Ordering::SeqCst) == 1);
    ensure!(committed.load(Ordering::SeqCst) == 0);
    ensure!(
        recorded.lock().is_empty(),
        "an abandoned event recorded dedup"
    );
    ensure!(committed_json_value(&cells, key, "cart").await?.is_none());
    Ok(())
}
