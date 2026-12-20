//! Owner-session construction, and the committed or provisional state seeding
//! that runs through the real keyed-state lifecycle.

use crate::loader::MemoryLoader;
use crate::segment::partition_segment_id;
use crate::state::descriptor::StateDescriptor;
use crate::state::identity::StateKey;
use crate::state::memory::{MemoryCellStore, MemoryCells};
use crate::state::registry::{CollectionDef, CollectionDefRegistry};
use crate::state::session::StageResult;
use crate::state::store::CellStore;
use crate::state::tests::support::{
    MemoryDeduplicationStore, SessionOver, probe, promote_fully, session_over, stage_one_attempt,
};
use crate::state_reader::PartitionCount;
use crate::state_reader::partition_for_key;
use crate::{Key, Topic};
use color_eyre::eyre::{Result, eyre};
use std::future::Future;
use std::sync::Arc;

// --- Owner-write harness ----------------------------------------------------

/// A registry with `descriptor` registered under `def`.
pub(crate) fn registry_of<D: StateDescriptor>(
    descriptor: &D,
    def: CollectionDef,
) -> Result<Arc<CollectionDefRegistry>> {
    let mut registry = CollectionDefRegistry::default();
    registry
        .register(descriptor, def)
        .map_err(|e| eyre!("register: {e}"))?;
    Ok(Arc::new(registry))
}

/// The segment the owner writes under for one source, which the reader also
/// recomputes independently. Tests call this instead of hand-building a
/// segment id.
pub(crate) fn source_state_key(
    topic: Topic,
    group: &str,
    key: &Key,
    count: PartitionCount,
) -> Result<StateKey> {
    let partition =
        partition_for_key(key.as_bytes(), count).map_err(|e| eyre!("partition: {e}"))?;
    Ok(StateKey::new(
        partition_segment_id(topic, partition, group),
        key.clone(),
    ))
}

/// Stages and promotes the event's staged cells.
/// An incomplete promote fails the seed on both memory and Cassandra.
async fn promote<C: CellStore>(session: SessionOver<C>) -> Result<()> {
    if let StageResult::Staged(staged) = stage_one_attempt(&session).await? {
        promote_fully(staged).await?;
    }
    Ok(())
}

/// Stages without promoting: the staged provisional cells are durable,
/// but the committed value stays at its prior contents. This is the
/// commit-to-promote window; a cross-group reader must read `prev` from it.
/// Dropping the stage result leaves the write in the "committed step not yet
/// applied" state.
async fn stage_only<C: CellStore>(session: SessionOver<C>) -> Result<()> {
    let _staged = stage_one_attempt(&session).await?;
    Ok(())
}

/// Binds `descriptor` to a fresh owner session over `cell`, runs `ops` against
/// the handle, then commits (promote). The backend-generic seeding primitive:
/// the memory and Cassandra reader backends both write committed state through
/// it, only their `cell` differing.
pub(in crate::state_reader::tests) async fn owner_commit_cell<C, D, F, Fut>(
    cell: C,
    registry: &Arc<CollectionDefRegistry>,
    state_key: &StateKey,
    descriptor: D,
    event: u128,
    ops: F,
) -> Result<()>
where
    C: CellStore,
    D: StateDescriptor,
    F: FnOnce(D::Handle<SessionOver<C>>) -> Fut,
    Fut: Future<Output = Result<()>>,
{
    let session = session_over(
        cell,
        MemoryDeduplicationStore::new(),
        MemoryLoader::new(),
        registry,
        state_key.clone(),
        probe(event),
        Arc::default(),
    );
    let handle = descriptor.bind(&session).map_err(|e| eyre!("bind: {e}"))?;
    ops(handle).await?;
    promote(session).await
}

/// [`owner_commit_cell`] over an in-memory cell store. This is the
/// memory-backed seeding entry point the scripted probe and refresh suites
/// write through.
pub(crate) async fn owner_commit<D, F, Fut>(
    cells: &MemoryCells,
    registry: &Arc<CollectionDefRegistry>,
    state_key: &StateKey,
    descriptor: D,
    event: u128,
    ops: F,
) -> Result<()>
where
    D: StateDescriptor,
    F: FnOnce(D::Handle<SessionOver<MemoryCellStore>>) -> Fut,
    Fut: Future<Output = Result<()>>,
{
    let cell = MemoryCellStore::new(cells.clone());
    owner_commit_cell(cell, registry, state_key, descriptor, event, ops).await
}

/// [`owner_commit`], but stops after staging and never promotes. Tests use
/// it to drive reads of provisional state.
pub(in crate::state_reader::tests) async fn owner_stage<D, F, Fut>(
    cells: &MemoryCells,
    registry: &Arc<CollectionDefRegistry>,
    state_key: &StateKey,
    descriptor: D,
    event: u128,
    ops: F,
) -> Result<()>
where
    D: StateDescriptor,
    F: FnOnce(D::Handle<SessionOver<MemoryCellStore>>) -> Fut,
    Fut: Future<Output = Result<()>>,
{
    let cell = MemoryCellStore::new(cells.clone());
    let session = session_over(
        cell,
        MemoryDeduplicationStore::new(),
        MemoryLoader::new(),
        registry,
        state_key.clone(),
        probe(event),
        Arc::default(),
    );
    let handle = descriptor.bind(&session).map_err(|e| eyre!("bind: {e}"))?;
    ops(handle).await?;
    stage_only(session).await
}
