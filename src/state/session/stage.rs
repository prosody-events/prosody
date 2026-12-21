//! Staging, abort, and resolution of a session's collections.

use super::SessionInner;
use super::sealed::{
    Clean, MessageMarker, Rejection, StageResult, Staged, StagedCollection, unmark,
};
use crate::coordinator::Transactional;
use crate::error::RetryAlert;
use crate::state::access::StateAccessError;
use crate::state::cell::{ProvisionalWrite, Values};
use crate::state::cell_key::{CellKey, Section};
use crate::state::dirty::{ClearedSections, DirtyVal, ResolvedCells, TouchedCollectionNames};
use crate::state::fanout::CollectionBudget;
use crate::state::identity::{CollectionId, CollectionRef};
use crate::state::marker::{EventEvidence, FrozenStage, LaterIds, SectionClear, StageId};
use crate::state::publication::PublicationStore;
use crate::state::publisher::TopicRoutes;
use crate::state::registry::CollectionDefRegistry;
use crate::state::resolve::resolve_event_marker;
use crate::state::retry::{Step, StepOutcome, retry_step, retry_until_done};
use crate::state::store::{CELL_BATCH, CellBuffer, CellRead, CellStore, CoordinateBatch};
use crate::state::{
    CommitDecision, CommitMode, EventRef, SHARD_FANOUT_CONCURRENCY, STATE_FANOUT_CONCURRENCY,
    StateBackend, StateKey, StateName, StateType,
};
use bytes::Bytes;
use futures::stream::{self, StreamExt, TryStreamExt};
use std::iter::from_fn;
use std::sync::Arc;
use tokio::task::coop::cooperative;

/// What a rejected restore costs.
const STAGED_CELLS_STAY: &str = "The store rejected the restore. The staged changes stay until \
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
/// [`StagedCollection`] record that the stage result promotes or restores.
/// Returns `None` when there is nothing to stage, and for a `ReadUncommitted`
/// collection, which writes resolved values at stage time.
/// A `Cleared` cell in a cleared section is dropped on both arms. The clear's
/// gap erase covers it, so the write stays row-disjoint.
async fn stage_collection<B: StateBackend, L>(
    session: &SessionInner<B, L>,
    event: EventRef,
    id: CollectionId,
    evidence: &EventEvidence,
) -> Result<Option<StagedCollection>, StateAccessError> {
    let SessionInner {
        overlay,
        registry,
        routes,
        ..
    } = session;
    let lower = overlay.lower();
    let cleared = overlay.dirty().cleared_sections(&id);
    let cells = overlay.dirty().collection_snapshot(&id);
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
            // The committed projection of a cell this event staged is its
            // `prev`. Thus, a retry re-stages over the same base (idempotent).
            // A `Set` cell in a cleared section keeps its committed pre-clear
            // `prev` this way.

            // `cooperative` adds a yield point per batch. `buffered` preserves
            // order and bounds concurrency; order is inert here because marker
            // and clear freezing sort internally and settle is row-disjoint.
            // Drop cells that a section clear subsumes first, so the batch
            // stays row-disjoint. Size the buffer once from the pre-filter
            // snapshot; the filter can only shrink it.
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
/// erase covers it and the write must stay row-disjoint. The routing row
/// becomes durable before the cells.
async fn write_direct<S: CellStore, P: PublicationStore>(
    lower: &S,
    routes: &TopicRoutes<P>,
    collection: &CollectionRef,
    cleared: &ClearedSections,
    mut cells: ResolvedCells,
) -> Result<(), StateAccessError> {
    cells.retain(|(cell, data)| data.is_some() || !cleared.contains(&cell.section));
    if cells.is_empty() && cleared.is_empty() {
        return Ok(());
    }
    let clears: Vec<SectionClear> = cleared
        .iter()
        .map(|&section| SectionClear::frozen_resolved(section, &cells))
        .collect();
    routes.ensure(collection.id()).await?;
    lower
        .write_resolved(collection, &cells, &clears)
        .await
        .map_err(|e| StateAccessError::store(&e))
}

/// The evidence of a new stage of `names`. Its touched list is the sorted
/// `ReadCommitted` collections among `names`; a rejected stage restores them.
pub(super) fn new_evidence<B: StateBackend, L>(
    session: &SessionInner<B, L>,
    names: &TouchedCollectionNames,
    dedup: Option<MessageMarker>,
    run: LaterIds,
) -> EventEvidence {
    let mut touched: TouchedCollectionNames = names
        .iter()
        .filter(|(kind, name)| {
            session.registry.commit_mode_for(*kind, name) == CommitMode::ReadCommitted
        })
        .cloned()
        .collect();
    touched.sort_unstable();
    EventEvidence {
        stage: StageId::new(),
        touched: Arc::from(&touched[..]),
        evidence_ttl: session.dedup_ttl,
        dedup: dedup.map(MessageMarker::into_uuid),
        run,
    }
}

/// Stages the buffered changes of the collections `names` as `event`, under
/// the stage id of `evidence`.
///
/// Every collection stages concurrently, and each stage call returns before
/// this function returns. A chunk write that failed or timed out can still
/// reach the store after a restore reads the markers. Such a write carries this
/// stage id, which no `Committed` row certifies. It returns `None` when no
/// `ReadCommitted` collection staged. Failure removes the admission proof.
async fn stage_event<B: StateBackend, L>(
    session: &SessionInner<B, L>,
    event: EventRef,
    evidence: &EventEvidence,
    names: &TouchedCollectionNames,
) -> Result<Option<Staged<B::Cell, B::Checks>>, StateAccessError> {
    let SessionInner {
        overlay,
        state_key,
        checks,
        ..
    } = session;
    // Indices keep the closure free of a higher-ranked borrow.
    let budget = session.transactional.budget();
    let collections = stream::iter(0..names.len())
        .map(|index| {
            let (state_type, name) = &names[index];
            let id = CollectionId::new(state_key.clone(), *state_type, name.clone());
            budget.run(stage_collection(session, event, id, evidence))
        })
        .buffer_unordered(STATE_FANOUT_CONCURRENCY)
        // Fold without a short circuit, so every stage call returns before a
        // restore reads the markers. A `try_fold` would drop the stage calls
        // of other collections, and more late writes would reach the store
        // after the restore.
        .fold(
            Ok(Vec::with_capacity(names.len())),
            |acc, staged| async move {
                match (acc, staged) {
                    (Ok(mut acc), Ok(staged)) => {
                        acc.extend(staged);
                        Ok(acc)
                    }
                    (Err(error), _) | (_, Err(error)) => Err(error),
                }
            },
        )
        .await;
    let collections = match collections {
        Ok(collections) => collections,
        Err(error) => {
            unmark(checks, &state_key.key).await;
            return Err(error);
        }
    };
    Ok((!collections.is_empty()).then(|| Staged {
        store: overlay.lower().clone(),
        budget,
        collections,
        checks: checks.clone(),
        key: state_key.key.clone(),
        later: evidence.run.clone(),
    }))
}

/// Stages the collections `names` as `event`, under `evidence`. Repeats each
/// failure until the store rejects the stage or shutdown stops it. `step`
/// names the step in the log events. A rejection holds the store's error and
/// the touched collections, for a restore. It never drains the buffer: the
/// caller drains it after a successful stage.
pub(super) async fn stage<B: StateBackend, L>(
    session: &SessionInner<B, L>,
    event: EventRef,
    names: &TouchedCollectionNames,
    evidence: EventEvidence,
    step: Step<'_>,
    alert: &RetryAlert,
) -> StageResult<B::Cell, B::Checks> {
    let outcome = retry_step(
        alert,
        || session.termination.is_shutdown(),
        step,
        || stage_event(session, event, &evidence, names),
    )
    .await;
    match outcome {
        StepOutcome::Done(Some(staged)) => StageResult::Staged(staged),
        StepOutcome::Done(None) => StageResult::Clean(Clean(evidence.run)),
        StepOutcome::Skip(error) => {
            StageResult::Rejected(Rejection::new(session, evidence.touched, error))
        }
        StepOutcome::Abandon => StageResult::Abandoned,
    }
}

/// Restores stage residue after every concurrent stage call has returned.
/// Returns `false` when shutdown stopped a restore.
pub(super) async fn abort_stages<S: CellStore>(
    store: &S,
    registry: &CollectionDefRegistry,
    key: &StateKey,
    touched: &[(StateType, StateName)],
    budget: &CollectionBudget,
    alert: &RetryAlert,
    shutdown: &(impl Fn() -> bool + Sync),
) -> bool {
    stream::iter(0..touched.len())
        .map(|index| {
            let (kind, name) = &touched[index];
            cooperative(async move {
                let collection = CollectionRef::new(
                    CollectionId::new(key.clone(), *kind, name.clone()),
                    registry.ttl_for(*kind, name),
                );
                let step = Step {
                    action: "restore the collections of a rejected stage",
                    key: None,
                    collection: Some(name.as_str()),
                    on_rejection: STAGED_CELLS_STAY,
                };
                let outcome = retry_step(alert, shutdown, step, || {
                    budget.run(async {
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
    budget: &CollectionBudget,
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
                                   the store accepts them, so Prosody retries every second. Find \
                                   why the store rejects this write.",
                };
                retry_until_done(alert, shutdown, step, || {
                    budget.run(store.commit_provisional(
                        &staged.collection,
                        staged.stage.marker(),
                        staged.stage.writes(),
                    ))
                })
                .await
            })
        })
        .buffer_unordered(STATE_FANOUT_CONCURRENCY)
        .fold(true, |all, done| async move { all && done })
        .await
}

/// Restores every staged collection concurrently. Returns `false` when
/// shutdown stopped a restore.
pub(super) async fn abort_collections<S: CellStore>(
    store: &S,
    budget: &CollectionBudget,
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
                    action: "restore the staged changes",
                    key: None,
                    collection: Some(staged.collection.id().name().as_str()),
                    on_rejection: STAGED_CELLS_STAY,
                };
                let outcome = retry_step(alert, shutdown, step, || {
                    budget.run(store.abort_provisional(&staged.collection, staged.stage.writes()))
                })
                .await;
                !matches!(outcome, StepOutcome::Abandon)
            })
        })
        .buffer_unordered(STATE_FANOUT_CONCURRENCY)
        .fold(true, |all, done| async move { all && done })
        .await
}
