//! A keyed-state session over a memory backend, for tests that drive the
//! real lifecycle over a cell store of their choice.

use super::MemoryDeduplicationStore;
use crate::consumer::partition::ShutdownPhase;
use crate::loader::MemoryLoader;
use crate::state::dirty::DirtyStore;
use crate::state::publisher::TopicRoutes;
use crate::state::registry::CollectionDefRegistry;
use crate::state::session::{KeyedStateSession, SessionParts, TerminationWatch};
use crate::state::store::CellStore;
use crate::state::{EventRef, MemoryBackend, StateKey};
use crate::timers::duration::CompactDuration;
use serde_json::Value;
use std::sync::Arc;
use tokio::sync::watch;

/// The backend of a test session over the cell store `C`.
type MemorySessionBackend<C> = MemoryBackend<MemoryDeduplicationStore, C>;

/// A test session over the cell store `C`.
pub(crate) type MemorySession<C> = KeyedStateSession<MemorySessionBackend<C>, MemoryLoader<Value>>;

/// A session of `event` for `state_key` over `cell`, which writes its dirty
/// state to `dirty`. Shutdown and cancellation never fire: a dropped sender
/// leaves the receiver at its last value.
pub(crate) fn memory_session<C: CellStore>(
    cell: C,
    dedup: MemoryDeduplicationStore,
    registry: &Arc<CollectionDefRegistry>,
    state_key: &StateKey,
    event: EventRef,
    dirty: Arc<DirtyStore>,
) -> MemorySession<C> {
    let (_shutdown_tx, shutdown_rx) = watch::channel(ShutdownPhase::default());
    let (_cancel_tx, cancel_rx) = watch::channel(false);
    KeyedStateSession::new(SessionParts::<MemorySessionBackend<C>, _> {
        cell,
        dirty,
        dedup,
        loader: MemoryLoader::new(),
        registry: registry.clone(),
        state_key: state_key.clone(),
        event,
        dedup_ttl: CompactDuration::new(30),
        checks: (),
        routes: TopicRoutes::Unpublished,
        termination: TerminationWatch::new(shutdown_rx, cancel_rx),
    })
}
