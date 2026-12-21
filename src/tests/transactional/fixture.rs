//! The promotion fixture: keyed-state sessions over the memory cell store,
//! gates on the promotion of each collection, and a reader of committed
//! state.

use super::oracle::{Call, Field, Op, State};
use crate::consumer::middleware::deduplication::DeduplicationStore;
use crate::consumer::partition::ShutdownPhase;
use crate::coordinator::Transactional;
use crate::error::ErrorCategory;
use crate::loader::MemoryLoader;
use crate::state::cached::Cached;
use crate::state::descriptor::map::entry_cell_for;
use crate::state::descriptor::{
    MapDescriptor, StateDescriptor, ValueDescriptor, map_state, value_state,
};
use crate::state::fjall::test_db;
use crate::state::memory::{MemoryCellStore, MemoryCells};
use crate::state::order_codec::{OrderedKeyCodec, Utf8KeyCodec};
use crate::state::publisher::TopicRoutes;
use crate::state::registry::{CollectionDef, CollectionDefRegistry};
use crate::state::session::sealed::Staged;
use crate::state::session::{KeyedStateSession, SessionParts, StageResult, TerminationWatch};
use crate::state::tests::cell_suite::{FailingCellStore, Poison, PoisonHandle, value_cell};
use crate::state::tests::support::{
    CountingCellStore, HoldingCellStore, Holds, MemoryDeduplicationStore, SessionOver, probe,
    promote_fully, stage_one_attempt,
};
use crate::state::{
    CollectionId, EventRef, MemoryBackend, STATE_FANOUT_CONCURRENCY, StateKey, StateName, StateType,
};
use crate::timers::duration::CompactDuration;
use color_eyre::eyre::{Report, Result, bail, eyre};
use futures::stream::{self, StreamExt, TryStreamExt};
use serde_json::Value;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;
use tokio::task::coop::cooperative;
use uuid::Uuid;

/// The value collection that each call sets.
pub(super) const LEDGER: &str = "tx_ledger";

/// The map collection that each call sets or clears.
pub(super) const INDEX: &str = "tx_index";

/// The hang-guard of each wait. It detects a hang and is never the assertion.
pub(super) const GUARD: Duration = Duration::from_mins(1);

/// The cell store of the sessions: the production cache over the gates, over
/// a store that can reject stages, over the memory store.
pub(super) type Store = Cached<HoldingCellStore<FailingCellStore<MemoryCellStore>>>;

/// The keyed state of the next owner of the segment of a [`Fixture`]. It
/// shares the durable memory cells and the dedup store, as after a crash.
pub(super) struct Restarted<'a> {
    /// A cell store with a cold cache over the same cells. It counts each
    /// durable call of every restarted owner.
    pub(super) cell: Cached<CountingCellStore<MemoryCellStore>>,
    /// The collections of the fixture.
    pub(super) registry: Arc<CollectionDefRegistry>,
    /// The segment of the fixture.
    pub(super) segment: Uuid,
    /// The dedup store of the fixture.
    pub(super) dedup: &'a MemoryDeduplicationStore,
}

/// Keyed-state sessions over the memory cell store for one fresh segment.
pub(super) struct Fixture {
    store: Store,
    /// The gates of the store. [`Holds::promotion`] parks the promotion of
    /// one collection before it reaches the memory store.
    pub(super) holds: Arc<Holds>,
    /// The rejections of the store. No rejection is armed at first.
    poison: PoisonHandle,
    registry: Arc<CollectionDefRegistry>,
    dedup: MemoryDeduplicationStore,
    /// The cells under the store, which a reader outside the owner reads.
    cells: MemoryCells,
    /// The cells as each restarted owner sees them. Clones share the counts.
    restarts: CountingCellStore<MemoryCellStore>,
    segment: Uuid,
}

impl Fixture {
    /// A fixture over fresh memory cells, with the fjall database keyspace
    /// `name`. The ledger and the index are `ReadCommitted` collections
    /// without a TTL.
    pub(super) fn new(name: &str) -> Result<Self> {
        let mut registry = CollectionDefRegistry::default();
        registry.register(&ledger(), CollectionDef::new(None))?;
        registry.register(&index(), CollectionDef::new(None))?;

        let cells = MemoryCells::new();
        let poison = PoisonHandle::default();
        let failing =
            FailingCellStore::with_handle(MemoryCellStore::new(cells.clone()), poison.clone());
        let holding = HoldingCellStore::new(failing);
        let holds = holding.holds();
        Ok(Self {
            store: Cached::new(test_db::cache(name)?, holding),
            holds,
            poison,
            registry: Arc::new(registry),
            dedup: MemoryDeduplicationStore::default(),
            restarts: CountingCellStore::new(MemoryCellStore::new(cells.clone())),
            cells,
            segment: Uuid::new_v4(),
        })
    }

    /// Runs the state changes of `call` as event `event`, and stages them.
    pub(super) async fn stage(
        &self,
        call: &Call,
        event: u128,
        transactional: impl Transactional,
    ) -> Result<Staged<Store, ()>> {
        let session = self.session(&call.key, event, transactional);
        let ledger = ledger()
            .bind(&session)
            .map_err(|error| eyre!("bind the ledger: {error}"))?;
        let index = index()
            .bind(&session)
            .map_err(|error| eyre!("bind the index: {error}"))?;
        for op in &call.ops {
            match op {
                Op::Ledger(value) => ledger.set(value.clone()).await?,
                Op::Index(entry, value) => index.set(entry.as_str(), value.clone()).await?,
                Op::ClearIndex => index.clear().await?,
            }
        }
        match stage_one_attempt(&session).await? {
            StageResult::Staged(staged) => Ok(staged),
            StageResult::Clean(_) => bail!("the call changed no `ReadCommitted` collection"),
            StageResult::Rejected(_) | StageResult::Abandoned => {
                bail!("the stage failed on a healthy store")
            }
        }
    }

    /// Rejects each later stage write of the collection `name` as
    /// `Permanent`.
    pub(super) fn reject_stages(&self, name: &str) -> Result<()> {
        let poison = Poison::WriteProvisional(StateName::try_new(name)?, ErrorCategory::Permanent);
        *self.poison.lock() = Some(poison);
        Ok(())
    }

    /// Stages and promotes `call` as event `event`, with no gate armed.
    pub(super) async fn commit(&self, call: &Call, event: u128) -> Result<()> {
        promote_fully(self.stage(call, event, ()).await?).await
    }

    /// The count of the provisional cells of the collection `name` of
    /// `key`: the staged evidence that recovery promotes.
    pub(super) async fn provisional(&self, key: &str, name: &str) -> Result<usize> {
        let id = CollectionId::new(
            self.state_key(key),
            StateType::Application,
            StateName::try_new(name)?,
        );
        Ok(self.cells.provisional_coordinates(&id).await.len())
    }

    /// The committed value of each field of `fields`, as a reader outside
    /// the owner sees it. The reads run concurrently.
    pub(super) async fn committed<'a>(
        &self,
        fields: impl IntoIterator<Item = &'a Field>,
    ) -> Result<State> {
        stream::iter(fields)
            .map(|field| {
                cooperative(
                    async move { Ok::<_, Report>((field.clone(), self.read(field).await?)) },
                )
            })
            .buffer_unordered(STATE_FANOUT_CONCURRENCY)
            .try_collect()
            .await
    }

    /// The committed value of `field`.
    async fn read(&self, field: &Field) -> Result<Option<Value>> {
        let (key, name, cell) = match field {
            Field::Ledger(key) => (key, LEDGER, value_cell()),
            Field::Index(key, entry) => (key, INDEX, entry_cell_for(&Utf8KeyCodec::encode(entry))),
        };
        let id = CollectionId::new(
            self.state_key(key),
            StateType::Application,
            StateName::try_new(name)?,
        );
        let bytes = self.cells.read_committed(&id, cell.as_ref()).await;
        Ok(bytes
            .map(|bytes| serde_json::from_slice(&bytes))
            .transpose()?)
    }

    /// A session of event `event` for `key`, whose partition sends
    /// transactionally through `transactional`. Shutdown and cancellation
    /// never fire.
    pub(super) fn session<T: Transactional>(
        &self,
        key: &str,
        event: u128,
        transactional: T,
    ) -> SessionOver<Store, MemoryDeduplicationStore, MemoryLoader<Value>, T> {
        self.event_session(key, probe(event), transactional)
    }

    /// A message or timer session on this partition.
    pub(super) fn event_session<T: Transactional>(
        &self,
        key: &str,
        event: EventRef,
        transactional: T,
    ) -> SessionOver<Store, MemoryDeduplicationStore, MemoryLoader<Value>, T> {
        let (_shutdown, shutdown) = watch::channel(ShutdownPhase::default());
        let (_cancel, cancel) = watch::channel(false);
        KeyedStateSession::new(SessionParts::<MemoryBackend<_, _, T>, _> {
            cell: self.store.clone(),
            dirty: Arc::default(),
            dedup: self.dedup.clone(),
            loader: MemoryLoader::new(),
            registry: self.registry.clone(),
            state_key: self.state_key(key),
            event,
            dedup_ttl: CompactDuration::new(30),
            checks: (),
            routes: TopicRoutes::Unpublished,
            transactional,
            termination: TerminationWatch::new(shutdown, cancel),
        })
    }

    /// The dedup store of the sessions.
    pub(super) fn dedup(&self) -> MemoryDeduplicationStore {
        self.dedup.clone()
    }

    /// Whether the dedup store recorded event `event`.
    pub(super) async fn recorded(&self, event: u128) -> Result<bool> {
        Ok(self.dedup.exists(Uuid::from_u128(event)).await?)
    }

    /// The keyed state of a new owner of the segment: the dedup store and a
    /// cell store over the same memory cells, with a cold cache in the fjall
    /// keyspace `name`.
    pub(super) fn restarted(&self, name: &str) -> Result<Restarted<'_>> {
        Ok(Restarted {
            cell: Cached::new(test_db::cache(name)?, self.restarts.clone()),
            registry: self.registry.clone(),
            segment: self.segment,
            dedup: &self.dedup,
        })
    }

    /// What every restarted owner did to the cells so far: the listed cells
    /// that it read, and its durable writes.
    pub(super) fn restart_cost(&self) -> (usize, usize) {
        let restarts = &self.restarts;
        (restarts.provisional_cells(), restarts.durable_writes())
    }

    /// The state key of `key` in the segment of the fixture.
    fn state_key(&self, key: &str) -> StateKey {
        StateKey::new(self.segment, Arc::from(key))
    }
}

/// The ledger collection.
pub(super) fn ledger() -> ValueDescriptor {
    value_state(LEDGER)
}

/// The index collection.
pub(super) fn index() -> MapDescriptor<Utf8KeyCodec> {
    map_state(INDEX)
}
