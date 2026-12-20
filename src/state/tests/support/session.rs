//! A keyed-state session over a test backend, for tests that drive the real
//! lifecycle over a cell store, a dedup store and a loader of their choice.

use super::MemoryDeduplicationStore;
use crate::consumer::middleware::deduplication::DeduplicationStore;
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

/// A test session over the cell store `C`, the dedup store `D`, the loader
/// `L` and the transactional sends `T`.
pub(crate) type SessionOver<C, D = MemoryDeduplicationStore, L = MemoryLoader<Value>, T = ()> =
    KeyedStateSession<MemoryBackend<D, C, T>, L>;

/// A session of `event` for `state_key` over `cell` and `dedup`, which writes
/// its dirty state to `dirty`. Shutdown and cancellation never fire: a
/// dropped sender leaves the receiver at its last value.
pub(crate) fn session_over<C: CellStore, D: DeduplicationStore, L>(
    cell: C,
    dedup: D,
    loader: L,
    registry: &Arc<CollectionDefRegistry>,
    state_key: StateKey,
    event: EventRef,
    dirty: Arc<DirtyStore>,
) -> SessionOver<C, D, L> {
    let (_shutdown_tx, shutdown_rx) = watch::channel(ShutdownPhase::default());
    let (_cancel_tx, cancel_rx) = watch::channel(false);
    KeyedStateSession::new(SessionParts::<MemoryBackend<D, C>, _> {
        cell,
        dirty,
        dedup,
        loader,
        registry: registry.clone(),
        state_key,
        event,
        dedup_ttl: CompactDuration::new(30),
        checks: (),
        routes: TopicRoutes::Unpublished,
        transactional: (),
        termination: TerminationWatch::new(shutdown_rx, cancel_rx),
    })
}
