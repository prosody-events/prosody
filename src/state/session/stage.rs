//! Staging, abort, and resolution of a session's collections.

use super::SessionInner;
use super::sealed::{Rejection, Staged, StagedCollection};
use crate::error::RetryAlert;
use crate::state::CommitDecision;
use crate::state::access::StateAccessError;
use crate::state::backend::AdmissionChecks;
use crate::state::cell::{ProvisionalWrite, Values};
use crate::state::cell_key::{CellKey, Section};
use crate::state::dirty::{CellSnapshot, ClearedSections, DirtyVal, ResolvedCells};
use crate::state::identity::{CollectionId, CollectionRef};
use crate::state::marker::{EventEvidence, FrozenStage, SectionClear, StageId};
use crate::state::publication::PublicationStore;
use crate::state::publisher::TopicRoutes;
use crate::state::registry::CollectionDefRegistry;
use crate::state::resolve::resolve_event_marker;
use crate::state::retry::{Step, StepOutcome, retry_step, retry_until_done};
use crate::state::store::{CELL_BATCH, CellBuffer, CellRead, CellStore, CoordinateBatch};
use crate::state::{
    CommitMode, SHARD_FANOUT_CONCURRENCY, STATE_FANOUT_CONCURRENCY, StateBackend, StateKey,
    StateName, StateType,
};
use bytes::Bytes;
use futures::stream::{self, StreamExt, TryStreamExt};
use std::iter::from_fn;
use std::sync::Arc;
use tokio::task::coop::cooperative;
use tracing::warn;
use uuid::Uuid;

/// What a rejected rollback costs.
const STAGED_CELLS_STAY: &str = "The store rejected the rollback. The staged changes stay until \
                                 admission resolves them before the next event for the key.";

/// One batch-read unit of a `ReadCommitted` stage: a section's contiguous
/// `≤CELL_BATCH` survivor run, its coordinate batch, and the dirty records —
/// in the same order — each batched committed base pairs with. `batch` aligns
/// 1:1 with `records` by construction (each is built from the same run).
struct StageChunk {
    section: Section,
    batch: CoordinateBatch,
    records: CellBuffer<(CellKey, Option<Bytes>)>,
}

/// Splits order-preserved survivors (sorted by `(section, coordinate)`) into
/// per-section `≤CELL_BATCH` [`StageChunk`]s. Concatenating the chunks' records
/// reproduces the input; each chunk's `batch` is built from its own records, so
/// it aligns 1:1 with them. Splitting per section (not purely by count) keeps
/// every `get_many` call single-section, as its `section` argument requires.
fn stage_chunks<I: Iterator<Item = (CellKey, Option<Bytes>)>>(
    survivors: I,
) -> impl Iterator<Item = StageChunk> + use<I> {
    let mut it = survivors.peekable();
    from_fn(move || {
        // `Section` is `Copy`, so the peek borrow ends here, before `next_if`.
        let section = it.peek()?.0.section;
        let mut records: CellBuffer<(CellKey, Option<Bytes>)> = CellBuffer::new();
        while let Some(record) =
            it.next_if(|(cell, _)| cell.section == section && records.len() < CELL_BATCH.get())
        {
            records.push(record);
        }
        // `records` is non-empty (peek showed a same-section head) and
        // `≤CELL_BATCH`, so `chunks` yields exactly one batch. Bind it in its
        // own statement so the borrow of `records` ends before it is moved.
        let batch =
            CoordinateBatch::chunks(records.iter().map(|(cell, _)| cell.coordinate.clone())).next();
        batch.map(|batch| StageChunk {
            section,
            batch,
            records,
        })
    })
}

/// Stages one collection's touched cells and returns the frozen
/// [`StagedCollection`] record that the receipt promotes or rolls back.
/// Returns `None` when there is nothing to stage, and for a `ReadUncommitted`
/// collection, which writes resolved values at stage time.
/// A `Cleared` cell in a cleared section is dropped on both arms. The clear's
/// gap erase covers it, so the write stays row-disjoint.
pub(super) async fn stage_collection<B: StateBackend, L>(
    session: &SessionInner<B, L>,
    id: CollectionId,
    cleared: ClearedSections,
    cells: CellSnapshot,
    evidence: &EventEvidence,
) -> Result<Option<StagedCollection>, StateAccessError> {
    let SessionInner {
        overlay,
        registry,
        event,
        routes,
        ..
    } = session;
    let (lower, event) = (overlay.lower(), *event);
    let collection_ref =
        CollectionRef::new(id.clone(), registry.ttl_for(id.state_type(), id.name()));
    let cleared = &cleared;
    let subsumed = |cell: &CellKey, value: &DirtyVal| {
        *value == DirtyVal::Cleared && cleared.contains(&cell.section)
    };
    match registry.commit_mode_for(id.state_type(), id.name()) {
        CommitMode::ReadCommitted => {
            let id = &id;
            // Read each surviving cell's committed base in per-section batches.
            // `lower` is the pre-overlay store.
            // The committed projection of a cell this event staged is its `prev`.
            // Thus, a retry re-stages over the same base (idempotent).
            // A `Set` cell in a cleared section keeps its committed pre-clear `prev` this
            // way.

            // `cooperative` adds a yield point per batch. `buffered` preserves order and
            // bounds concurrency; order is inert here because marker and clear
            // freezing sort internally and settle is row-disjoint. Drop cells that a
            // section clear subsumes first, so the batch stays row-disjoint.
            // Size the buffer once from the pre-filter snapshot; the filter can only
            // shrink it.
            let capacity = cells.len();
            let survivors = cells
                .into_iter()
                .filter(|(cell, value)| !subsumed(cell, value))
                .map(|(cell, value)| (cell, value.into_data()));
            let writes: Vec<(CellKey, ProvisionalWrite)> = stream::iter(stage_chunks(survivors))
                .map(|chunk| {
                    cooperative(async move {
                        let StageChunk {
                            section,
                            batch,
                            records,
                        } = chunk;
                        let bases =
                            CellRead::<Values>::read_many(lower, id, section, &batch.as_ref())
                                .await
                                .map_err(|e| StateAccessError::store(&e))?;
                        // `batch` holds the coordinates of `records`, so each
                        // base answers the record at its position.
                        let chunk_writes: CellBuffer<(CellKey, ProvisionalWrite)> = records
                            .into_iter()
                            .zip(bases.into_iter().map(|(committed, _)| committed))
                            .map(|((cell, data), prev)| {
                                (cell, ProvisionalWrite::new(data, prev, event))
                            })
                            .collect();
                        Ok::<_, StateAccessError>(chunk_writes)
                    })
                })
                .buffered(SHARD_FANOUT_CONCURRENCY)
                .try_fold(
                    Vec::with_capacity(capacity),
                    |mut acc, chunk_writes| async move {
                        acc.extend(chunk_writes);
                        Ok(acc)
                    },
                )
                .await?;
            if writes.is_empty() && cleared.is_empty() {
                return Ok(None);
            }
            // The marker lists exactly this stage's writes and frozen clears. A
            // clears-only collection stages no writes, but its Staged row still
            // lands so that promote applies the clear.
            let stage = FrozenStage::new(event, writes, cleared, evidence);
            routes.ensure(id).await?;
            lower
                .write_provisional(&collection_ref, stage.request())
                .await
                .map_err(|e| StateAccessError::store(&e))?;
            Ok(Some(StagedCollection {
                collection: collection_ref,
                stage,
            }))
        }
        CommitMode::ReadUncommitted => {
            let resolved: ResolvedCells = cells
                .into_iter()
                .map(|(cell, value)| (cell, value.into_data()))
                .collect();
            write_direct(lower, routes, &collection_ref, cleared, resolved).await?;
            Ok(None)
        }
    }
}

/// Writes resolved cells and their frozen section clears in one direct write.
/// A `Cleared` cell in a cleared section is dropped, because the clear's gap
/// erase covers it and the write must stay row-disjoint. Returns `false` when
/// there is nothing to write. The routing row becomes durable before the
/// cells.
pub(super) async fn write_direct<S: CellStore, P: PublicationStore>(
    lower: &S,
    routes: &TopicRoutes<P>,
    collection: &CollectionRef,
    cleared: &ClearedSections,
    mut cells: ResolvedCells,
) -> Result<bool, StateAccessError> {
    cells.retain(|(cell, data)| data.is_some() || !cleared.contains(&cell.section));
    if cells.is_empty() && cleared.is_empty() {
        return Ok(false);
    }
    let clears: Vec<SectionClear> = cleared
        .iter()
        .map(|&section| SectionClear::frozen_resolved(section, &cells))
        .collect();
    routes.ensure(collection.id()).await?;
    lower
        .write_resolved(collection, &cells, &clears)
        .await
        .map_err(|e| StateAccessError::store(&e))?;
    Ok(true)
}

/// Stages one attempt's buffered changes under `stage`.
///
/// Every collection stages concurrently. Each stage call returns before this
/// function returns, so no stage write of this call is still in flight when
/// a restore reads the markers. Success drains the dirty buffer and returns
/// `None` when no `ReadCommitted` collection staged. Failure removes the
/// admission proof and leaves the dirty buffer whole for a repeat.
pub(super) async fn stage_event<B: StateBackend, L>(
    session: &SessionInner<B, L>,
    stage: StageId,
    dedup: Option<Uuid>,
) -> Result<Option<Staged<B::Cell, B::Checks>>, StateAccessError> {
    let SessionInner {
        overlay,
        registry,
        state_key,
        dedup_ttl,
        checks,
        ..
    } = session;
    let touched = overlay.dirty().touched(&state_key.key);
    let mut marker_touched = Vec::with_capacity(touched.len());
    for ((state_type, name), ..) in &touched {
        if registry.commit_mode_for(*state_type, name) == CommitMode::ReadCommitted {
            marker_touched.push((*state_type, name.clone()));
        }
    }
    marker_touched.sort_unstable();
    marker_touched.dedup();
    let evidence = EventEvidence {
        stage,
        touched: marker_touched.into(),
        evidence_ttl: *dedup_ttl,
        dedup,
    };
    let capacity = touched.len();
    let collections = stream::iter(touched)
        .map(|((state_type, name), cleared, cells)| {
            let id = CollectionId::new(state_key.clone(), state_type, name);
            cooperative(stage_collection(session, id, cleared, cells, &evidence))
        })
        .buffer_unordered(STATE_FANOUT_CONCURRENCY)
        // Fold without a short circuit: every stage call must return before
        // a restore reads the markers. A `try_fold` would drop stage writes
        // in flight, and they could land after the restore.
        .fold(Ok(Vec::with_capacity(capacity)), |acc, staged| async move {
            match (acc, staged) {
                (Ok(mut acc), Ok(staged)) => {
                    acc.extend(staged);
                    Ok(acc)
                }
                (Err(error), _) | (_, Err(error)) => Err(error),
            }
        })
        .await;
    let collections = match collections {
        Ok(collections) => collections,
        Err(error) => {
            if let Err(unmark_error) = checks.unmark(&state_key.key).await {
                warn!(error = %unmark_error, key = %state_key.key,
                    "cannot remove admission proof after stage failure");
            }
            return Err(error);
        }
    };
    overlay.dirty().clear_event(&state_key.key);
    Ok((!collections.is_empty()).then(|| Staged {
        store: overlay.lower().clone(),
        collections,
        checks: checks.clone(),
        key: state_key.key.clone(),
    }))
}

/// The `ReadCommitted` collections that a rejected stage touched. A failed
/// stage leaves the dirty buffer whole, so the buffer still names them.
pub(super) fn rejection<B: StateBackend, L>(session: &SessionInner<B, L>) -> Rejection<B::Cell> {
    let SessionInner {
        overlay,
        registry,
        state_key,
        ..
    } = session;
    let mut touched = overlay.dirty().touched_collections(&state_key.key);
    touched
        .retain(|(kind, name)| registry.commit_mode_for(*kind, name) == CommitMode::ReadCommitted);
    Rejection {
        store: overlay.lower().clone(),
        registry: Arc::clone(registry),
        key: state_key.clone(),
        touched,
    }
}

/// Restores stage residue after every concurrent stage call has returned.
/// Returns `false` when shutdown stopped a rollback.
pub(super) async fn abort_stages<S: CellStore>(
    store: &S,
    registry: &CollectionDefRegistry,
    key: &StateKey,
    touched: &[(StateType, StateName)],
    alert: &RetryAlert,
    shutdown: impl Fn() -> bool + Sync,
) -> bool {
    stream::iter(0..touched.len())
        .map(|index| {
            let (kind, name) = &touched[index];
            let shutdown = &shutdown;
            cooperative(async move {
                let collection = CollectionRef::new(
                    CollectionId::new(key.clone(), *kind, name.clone()),
                    registry.ttl_for(*kind, name),
                );
                let step = Step {
                    action: "roll back the changes of a rejected stage",
                    key: None,
                    collection: Some(name.as_str()),
                    on_rejection: STAGED_CELLS_STAY,
                };
                let outcome = retry_step(alert, shutdown, step, || async {
                    if let Some(marker) = store.marker_state(collection.id()).await?.staged {
                        resolve_event_marker(
                            store,
                            &collection,
                            &marker,
                            CommitDecision::NotCommitted,
                        )
                        .await?;
                    }
                    Ok::<_, S::Error>(())
                })
                .await;
                !matches!(outcome, StepOutcome::Abandon)
            })
        })
        .buffer_unordered(STATE_FANOUT_CONCURRENCY)
        .fold(true, |all, done| async move { all && done })
        .await
}

/// Commits every staged collection concurrently. Repeats each failure until
/// the store accepts it. Returns `false` when shutdown stopped a commit.
pub(super) async fn resolve_collections<S: CellStore>(
    store: &S,
    collections: &[StagedCollection],
    alert: &RetryAlert,
    shutdown: &(impl Fn() -> bool + Sync),
) -> bool {
    // Indices keep the closure free of a higher-ranked borrow.
    stream::iter(0..collections.len())
        .map(|index| {
            let staged = &collections[index];
            cooperative(async move {
                let step = Step {
                    action: "commit the staged changes",
                    key: None,
                    collection: Some(staged.collection.id().name().as_str()),
                    on_rejection: "The store rejected the changes. The event cannot finish until \
                                   the store accepts them, so Prosody retries every second.",
                };
                retry_until_done(alert, shutdown, step, || {
                    store.commit_provisional(
                        &staged.collection,
                        staged.stage.marker(),
                        staged.stage.writes(),
                    )
                })
                .await
                .is_some()
            })
        })
        .buffer_unordered(STATE_FANOUT_CONCURRENCY)
        .fold(true, |all, done| async move { all && done })
        .await
}

/// Rolls back every staged collection concurrently. Returns `false` when
/// shutdown abandoned a rollback.
pub(super) async fn abort_collections<S: CellStore>(
    store: &S,
    collections: &[StagedCollection],
    alert: &RetryAlert,
    shutdown: &(impl Fn() -> bool + Sync),
) -> bool {
    // Indices keep the closure free of a higher-ranked borrow.
    stream::iter(0..collections.len())
        .map(|index| {
            let staged = &collections[index];
            cooperative(async move {
                let step = Step {
                    action: "roll back the staged changes",
                    key: None,
                    collection: Some(staged.collection.id().name().as_str()),
                    on_rejection: STAGED_CELLS_STAY,
                };
                let outcome = retry_step(alert, shutdown, step, || {
                    store.abort_provisional(&staged.collection, staged.stage.writes())
                })
                .await;
                !matches!(outcome, StepOutcome::Abandon)
            })
        })
        .buffer_unordered(STATE_FANOUT_CONCURRENCY)
        .fold(true, |all, done| async move { all && done })
        .await
}
