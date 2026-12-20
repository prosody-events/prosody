use super::*;
use crate::consumer::middleware::tests::test_support::cart;
use crate::loader::MemoryLoader;
use crate::state::descriptor::Registered;
use crate::state::memory::MemoryCellStore;
use crate::state::publisher::TopicRoutes;
use crate::state::registry::{CollectionDef, CollectionDefRegistry};
use crate::state::{EventRef, StateKey, StateName};
use color_eyre::eyre::{Result, bail, eyre};
use serde_json::json;
use std::future::ready;
use uuid::Uuid;

/// The value the hook read, or why the read failed.
type HookRead = Result<Option<serde_json::Value>, String>;

/// Records what its `after_commit` read returned, or the fence error. It
/// shows that the rejected-stage arm gives the hook a current context.
#[derive(Clone)]
struct SkipReadProbe {
    read: Arc<Mutex<Option<HookRead>>>,
}

impl FallibleHandler for SkipReadProbe {
    type Error = TestError;
    type Output = u64;
    type Payload = serde_json::Value;

    fn on_excise<C>(
        &self,
        _context: C,
        _message: ConsumerMessage<()>,
        _demand_type: DemandType,
    ) -> impl Future<Output = Result<Self::Output, Self::Error>>
    where
        C: EventContext<Payload = Self::Payload>,
    {
        ready(Ok(0))
    }

    fn on_message<C>(
        &self,
        _context: C,
        _message: ConsumerMessage<Self::Payload>,
        _demand_type: DemandType,
    ) -> impl Future<Output = Result<Self::Output, Self::Error>>
    where
        C: EventContext<Payload = Self::Payload>,
    {
        ready(Ok(0))
    }

    fn on_timer<C>(
        &self,
        _context: C,
        _trigger: Trigger,
        _demand_type: DemandType,
    ) -> impl Future<Output = Result<Self::Output, Self::Error>>
    where
        C: EventContext<Payload = Self::Payload>,
    {
        ready(Ok(0))
    }

    async fn after_commit<C>(&self, context: C, _result: Result<Self::Output, Self::Error>)
    where
        C: EventContext<Payload = Self::Payload>,
    {
        let outcome = match context.state(Registered::new(cart())) {
            Ok(handle) => handle.get().await.map_err(|e| e.to_string()),
            Err(e) => Err(format!("bind: {e}")),
        };
        *self.read.lock() = Some(outcome);
    }

    async fn after_abort<C>(&self, _context: C, _result: Result<Self::Output, Self::Error>)
    where
        C: EventContext<Payload = Self::Payload>,
    {
    }

    async fn shutdown(self) {}
}

impl SettlementHandler for SkipReadProbe {
    fn settlement(_result: Result<&Self::Output, &Self::Error>) -> Settlement {
        Settlement::Final
    }
}

/// The rejected-stage arm fires `after_commit` through `fire_apply_hooks`. A
/// nested retry resets the session and leaves the settle context stale. The
/// stamp makes it current before the hook reads. Without the stamp, the
/// read of the hook fails `Terminated`. The read must also return the committed base, not the
/// rejected write.
#[tokio::test]
async fn permanent_skip_hook_reads_through_the_stamp() -> Result<()> {
    use crate::consumer::middleware::tests::test_support::RecordingDedup;
    use crate::consumer::partition::ShutdownPhase;
    use crate::state::MemoryBackend;
    use crate::state::dirty::DirtyStore;
    use crate::state::memory::MemoryCells;
    use crate::state::session::sealed::StateLifecycle;
    use crate::state::session::{KeyedStateSession, SessionParts, TerminationWatch};
    use crate::state::tests::cell_suite::FailingCellStore;
    use crate::timers::duration::CompactDuration;
    use tokio::sync::watch;

    type RejectingStore = FailingCellStore<MemoryCellStore>;
    type RejectingBackend = MemoryBackend<RecordingDedup, RejectingStore>;

    let mut registry = CollectionDefRegistry::default();
    registry.register(&cart(), CollectionDef::new(None))?;
    let registry = Arc::new(registry);
    let dedup = RecordingDedup::new();
    // Poison the stage path so the attempt stage produces a rejected stage.
    let cell_store = FailingCellStore::failing_write_provisional(
        MemoryCellStore::new(MemoryCells::new()),
        StateName::try_new("cart")?,
        ErrorCategory::Permanent,
    );
    let (_shutdown_tx, shutdown_rx) = watch::channel(ShutdownPhase::default());
    let (_cancel_tx, cancel_rx) = watch::channel(false);
    let session: KeyedStateSession<RejectingBackend, MemoryLoader<serde_json::Value>> =
        KeyedStateSession::new(SessionParts {
            cell: cell_store,
            dirty: Arc::new(DirtyStore::new()),
            dedup,
            loader: MemoryLoader::new(),
            registry,
            state_key: StateKey::new(Uuid::from_u128(0x5C2), Arc::from("user-1")),
            event: EventRef::Message {
                dedup_id: Uuid::new_v4(),
            },
            dedup_ttl: CompactDuration::new(30),
            checks: (),
            routes: TopicRoutes::Unpublished,
            transactional: (),
            termination: TerminationWatch::new(shutdown_rx, cancel_rx),
        });

    // A nested retry resets the session. `reset` discards the empty dirty
    // overlay and opens the next attempt, so this clone is stale. Buffer
    // the poisoned write through a current clone, which shares the dirty
    // overlay. The attempt stage then stages the write and hits the poison. The settle
    // still receives the stale clone.
    session.reset(DispatchProof::for_test()).await;
    let live = session.in_middleware(DispatchProof::for_test());
    let live_ctx = MockEventContext::new().with_session(live);
    let live_handle = live_ctx
        .state(Registered::new(cart()))
        .map_err(|e| eyre!("bind live: {e}"))?;
    live_handle.set(json!({ "x": 1_i32 })).await?;

    let context = MockEventContext::new().with_session(session);
    let read = Arc::new(Mutex::new(None));
    let handler = SkipReadProbe { read: read.clone() };
    let (guard, committed, _aborted) = RecordingGuard::new();

    let _ = end_attempt(&context, LaterIds::default()).await;
    settle(&handler, context, One(guard, Ok(0))).await;

    assert_eq!(
        committed.load(Ordering::SeqCst),
        1,
        "the permanent-skip arm still commits",
    );
    match read.lock().clone() {
        Some(Ok(None)) => {}
        Some(Ok(Some(value))) => bail!("the hook read {value}, not the committed base"),
        Some(Err(e)) => bail!("the Skip-arm hook read was fenced: {e}"),
        None => bail!("after_commit never fired"),
    }
    Ok(())
}
