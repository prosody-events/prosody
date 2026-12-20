use super::*;
use crate::codec::JsonCodec;
use crate::consumer::middleware::deduplication::DeduplicationStore;
use crate::consumer::middleware::tests::test_support::RecordingDedup;
use crate::consumer::middleware::tests::test_support::TestLifecycleAccess;
use crate::consumer::partition::ShutdownPhase;
use crate::loader::MemoryLoader;
use crate::state::cell::Values;
use crate::state::collection::sealed::{ReadEngine, Reads, Session};
use crate::state::descriptor::value_state;
use crate::state::dirty::DirtyStore;
use crate::state::memory::{MemoryCellStore, MemoryCells};
use crate::state::publisher::TopicRoutes;
use crate::state::registry::{CollectionDef, CollectionDefRegistry};
use crate::state::session::sealed::StateLifecycle;
use crate::state::session::{KeyedStateSession, SessionParts, TerminationWatch};
use crate::state::store::CellStore;
use crate::state::tests::cell_suite::{FailingCellStore, Poison, PoisonHandle, value_cell};
use crate::state::{
    CollectionId, CollectionRef, EventRef, MemoryBackend, StateKey, StateName, StateType,
};
use crate::timers::duration::CompactDuration;
use bytes::Bytes;
use color_eyre::eyre::Result;
use std::future::ready;
use tokio::sync::watch;
use uuid::Uuid;

/// Which apply hook fired.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Hook {
    Commit,
    Abort,
}

/// Per hook firing, the bytes each probed collection's Value cell
/// answered — read through the event's own session
/// (`context.test_lifecycle()`), exactly the view a user hook gets. Read
/// errors are captured as strings so an erroring read fails the exact
/// assertion instead of vanishing.
type HookReads = Vec<(Hook, Vec<Result<Option<Bytes>, String>>)>;

/// Probe handler recording a raw read of each named collection inside
/// every apply hook. `on_message`/`on_timer` are unused — the settle
/// boundary is driven directly.
#[derive(Clone)]
struct HookProbe {
    names: Vec<StateName>,
    reads: Arc<Mutex<HookReads>>,
}

impl HookProbe {
    fn new(names: Vec<StateName>) -> Self {
        Self {
            names,
            reads: Arc::default(),
        }
    }

    fn reads(&self) -> HookReads {
        self.reads.lock().clone()
    }

    async fn record<C>(&self, hook: Hook, context: &C)
    where
        C: EventContext,
    {
        type Engine<S> = <S as Session>::Engine;
        let mut values = Vec::with_capacity(self.names.len());
        match context.test_lifecycle() {
            Ok(session) => {
                // One raw point read per probed collection, through the
                // session's own engine — the same command a user hook's
                // typed handle runs, minus the decode.
                let mut inner = Engine::<C::State>::begin_read(&session).await;
                for name in &self.names {
                    values.push(
                        <Engine<C::State> as Reads<C::State, Values>>::read_point(
                            &session,
                            &mut inner,
                            StateType::Application,
                            name,
                            value_cell().as_ref(),
                        )
                        .await
                        .map_err(|e| e.to_string()),
                    );
                }
            }
            Err(e) => values.push(Err(format!("lifecycle bind failed: {e}"))),
        }
        self.reads.lock().push((hook, values));
    }
}

impl FallibleHandler for HookProbe {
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
        self.record(Hook::Commit, &context).await;
    }

    async fn after_abort<C>(&self, context: C, _result: Result<Self::Output, Self::Error>)
    where
        C: EventContext<Payload = Self::Payload>,
    {
        self.record(Hook::Abort, &context).await;
    }

    async fn shutdown(self) {}
}

impl SettlementHandler for HookProbe {
    fn settlement(_result: Result<&Self::Output, &Self::Error>) -> Settlement {
        Settlement::Final
    }
}

/// Every dedup write requests shutdown and returns a transient error.
#[derive(Clone)]
struct FlushTripDedup {
    trip: MockEventContext,
    attempts: Arc<AtomicUsize>,
}

impl FlushTripDedup {
    fn new(trip: MockEventContext) -> Self {
        Self {
            trip,
            attempts: Arc::default(),
        }
    }
}

impl DeduplicationStore for FlushTripDedup {
    type Error = TestError;

    fn insert(&self, _dedup_id: Uuid) -> impl Future<Output = Result<(), Self::Error>> {
        self.attempts.fetch_add(1, Ordering::SeqCst);
        self.trip.request_shutdown();
        ready(Err(TestError(ErrorCategory::Transient, "record")))
    }

    fn exists(&self, _id: Uuid) -> impl Future<Output = Result<bool, Self::Error>> {
        ready(Ok(false))
    }
}

/// A dedup failure after promote aborts the source. A reset opened a later
/// attempt, so the context of the settle has an old scope. The abort hook
/// still reads the promoted value.
#[tokio::test(start_paused = true)]
async fn dedup_shutdown_hook_reads_the_committed_value() -> Result<()> {
    type TripBackend = MemoryBackend<FlushTripDedup, MemoryCellStore>;

    let cart = StateName::try_new("cart")?;
    let mut registry = CollectionDefRegistry::default();
    registry.register(&value_state::<JsonCodec>("cart"), CollectionDef::new(None))?;
    let registry = Arc::new(registry);
    // The stored clone shares the Arc'd shutdown watch with the typed
    // context below, so the dedup failure reaches settle's shutdown check.
    let base: MockEventContext = MockEventContext::new();
    let dedup = FlushTripDedup::new(base.clone());
    let cells = MemoryCells::new();
    let cell_store = MemoryCellStore::new(cells.clone());
    let state_key = StateKey::new(Uuid::from_u128(0xF1), Arc::from("user-1"));
    let cart_id = CollectionId::new(state_key.clone(), StateType::Application, cart.clone());

    cell_store
        .write_resolved(
            &CollectionRef::new(cart_id.clone(), None),
            &[(value_cell(), Some(Bytes::from_static(b"prev")))],
            &[],
        )
        .await?;

    let (_shutdown_tx, shutdown_rx) = watch::channel(ShutdownPhase::default());
    let (_cancel_tx, cancel_rx) = watch::channel(false);
    let session: KeyedStateSession<TripBackend, MemoryLoader<serde_json::Value>> =
        KeyedStateSession::new(SessionParts {
            cell: cell_store,
            dirty: Arc::new(DirtyStore::new()),
            dedup: dedup.clone(),
            loader: MemoryLoader::new(),
            registry,
            state_key,
            event: EventRef::Message {
                dedup_id: Uuid::from_u128(0xF1),
            },
            dedup_ttl: CompactDuration::new(30),
            checks: (),
            routes: TopicRoutes::Unpublished,
            transactional: (),
            termination: TerminationWatch::new(shutdown_rx, cancel_rx),
        });
    session.reset(DispatchProof::for_test()).await;
    session
        .seed(
            StateType::Application,
            &cart,
            &value_cell(),
            Some(b"staged"),
        )
        .await;
    let context = base.with_session(session.clone());

    let handler = HookProbe::new(vec![cart]);
    let (guard, committed, aborted) = RecordingGuard::new();

    let live = context.redispatch(DispatchProof::for_test());
    let _ = end_attempt(&live, LaterIds::default()).await;
    settle(&handler, context, One(guard, Ok(0))).await;

    assert_eq!(
        aborted.load(Ordering::SeqCst),
        1,
        "the ambiguous record abandons"
    );
    assert_eq!(committed.load(Ordering::SeqCst), 0);
    assert_eq!(
        dedup.attempts.load(Ordering::SeqCst),
        1,
        "exactly one record attempt preceded the shutdown — the ambiguity trigger",
    );
    assert_eq!(
        handler.reads(),
        vec![(Hook::Abort, vec![Ok(Some(Bytes::from_static(b"staged")))])],
        "after_abort reads the promoted value",
    );
    assert!(
        cells.provisional_coordinates(&cart_id).await.is_empty(),
        "the promote completed before the dedup write",
    );
    Ok(())
}

/// A rejected promote repeats until the store accepts it. The commit hook
/// then reads the promoted value of each collection, and no residue stays.
#[tokio::test(start_paused = true)]
async fn rejected_promote_repeats_until_the_hook_reads_promoted_values() -> Result<()> {
    type SplitStore = FailingCellStore<MemoryCellStore>;
    type SplitBackend = MemoryBackend<RecordingDedup, SplitStore>;

    let cart = StateName::try_new("cart")?;
    let wishlist = StateName::try_new("wishlist")?;
    let mut registry = CollectionDefRegistry::default();
    for name in ["cart", "wishlist"] {
        registry.register(&value_state::<JsonCodec>(name), CollectionDef::new(None))?;
    }
    let registry = Arc::new(registry);
    let dedup = RecordingDedup::new();
    let recorded = dedup.recorded();
    let cells = MemoryCells::new();
    let poison = PoisonHandle::default();
    let store = FailingCellStore::with_handle(MemoryCellStore::new(cells.clone()), poison.clone());
    let state_key = StateKey::new(Uuid::from_u128(0xF2), Arc::from("user-1"));
    let cart_id = CollectionId::new(state_key.clone(), StateType::Application, cart.clone());
    let wishlist_id =
        CollectionId::new(state_key.clone(), StateType::Application, wishlist.clone());

    for (id, base) in [(&cart_id, b"A0"), (&wishlist_id, b"B0")] {
        store
            .write_resolved(
                &CollectionRef::new(id.clone(), None),
                &[(value_cell(), Some(Bytes::from_static(base)))],
                &[],
            )
            .await?;
    }

    let (_shutdown_tx, shutdown_rx) = watch::channel(ShutdownPhase::default());
    let (_cancel_tx, cancel_rx) = watch::channel(false);
    let session: KeyedStateSession<SplitBackend, MemoryLoader<serde_json::Value>> =
        KeyedStateSession::new(SessionParts {
            cell: store.clone(),
            dirty: Arc::new(DirtyStore::new()),
            dedup,
            loader: MemoryLoader::new(),
            registry,
            state_key,
            event: EventRef::Message {
                dedup_id: Uuid::from_u128(0xF2),
            },
            dedup_ttl: CompactDuration::new(30),
            checks: (),
            routes: TopicRoutes::Unpublished,
            transactional: (),
            termination: TerminationWatch::new(shutdown_rx, cancel_rx),
        });
    session
        .seed(StateType::Application, &cart, &value_cell(), Some(b"A1"))
        .await;
    session
        .seed(
            StateType::Application,
            &wishlist,
            &value_cell(),
            Some(b"B1"),
        )
        .await;
    let context = MockEventContext::new().with_session(session);
    // Reject the promote of cart twice. The stage and the seeding writes
    // stay healthy.
    store.set_poison(Some(Poison::Limited(
        Box::new(Poison::Collection(cart.clone(), ErrorCategory::Permanent)),
        2,
    )));

    let handler = HookProbe::new(vec![cart, wishlist]);
    let (guard, committed, aborted) = RecordingGuard::new();

    let _ = end_attempt(&context, LaterIds::default()).await;
    settle(&handler, context, One(guard, Ok(0))).await;

    assert!(poison.lock().is_none(), "both promote rejections fired");
    assert_eq!(committed.load(Ordering::SeqCst), 1, "the event committed");
    assert_eq!(aborted.load(Ordering::SeqCst), 0);
    assert_eq!(
        recorded.lock().as_slice(),
        [Uuid::from_u128(0xF2)],
        "the session's own message marker recorded before the commit",
    );
    assert_eq!(
        handler.reads(),
        vec![(
            Hook::Commit,
            vec![
                Ok(Some(Bytes::from_static(b"A1"))),
                Ok(Some(Bytes::from_static(b"B1"))),
            ],
        )],
        "after_commit reads the promoted values",
    );
    assert!(
        cells.provisional_coordinates(&cart_id).await.is_empty(),
        "cart promoted after its rejections",
    );
    assert!(
        cells.provisional_coordinates(&wishlist_id).await.is_empty(),
        "wishlist promoted clean",
    );
    Ok(())
}
