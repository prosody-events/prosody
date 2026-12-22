//! Resolves admitted cells and durable event residue.

use super::SHARD_FANOUT_CONCURRENCY;
use super::cell::{
    Cell, Committed, Projection, ProvisionalCell, ProvisionalWrite, resolve_for_reader,
};
use super::cell_key::{CellKey, CellRef};
use super::identity::{CollectionId, CollectionRef};
use super::marker::StageId;
use super::marker::{EventMarker, MarkerState, ReaderEvidence};
use super::store::{CellBuffer, CellStore, section_batches};
use super::{
    CommitDecision, STATE_FANOUT_CONCURRENCY, StateAccessError, StateKey, StateName, StateType,
};
use crate::error::{ClassifyError, ErrorCategory};
use futures::{StreamExt, TryStreamExt, stream};
use std::error::Error;
use std::future::Future;
use std::sync::Arc;
use thiserror::Error;
use tokio::sync::OnceCell;
use tokio::task::coop::cooperative;

/// Resolves cells with one evidence snapshot per batch or scan.
/// Each marker is read at most once, on the first provisional cell.
/// Per-key serialization protects owner reads. Standalone reads accept this
/// snapshot.
/// The snapshot lives in a `OnceCell` so that each per-cell future of one
/// batch read can share the lookup through `&self`.
pub(crate) struct EvidenceLookup<'a, S> {
    store: &'a S,
    collection: &'a CollectionId,
    evidence: OnceCell<ReaderEvidence>,
}

impl<'a, S: CellStore> EvidenceLookup<'a, S> {
    pub(crate) fn new(store: &'a S, collection: &'a CollectionId) -> Self {
        Self {
            store,
            collection,
            evidence: OnceCell::new(),
        }
    }

    /// Resolves the cell at `key` through the evidence snapshot.
    pub(crate) async fn resolve<P: Projection>(
        &self,
        key: CellRef<'_>,
        raw: Cell<P>,
    ) -> Result<Committed<P>, S::Error> {
        if let Cell::Resolved(committed) = raw {
            return Ok(committed);
        }
        let (store, collection) = (self.store, self.collection);
        let evidence = self
            .evidence
            .get_or_try_init(|| async move {
                let state = store.marker_state(collection).await?;
                let staged_committed = match &state.staged {
                    Some(marker) => {
                        sibling_committed(collection, marker, |sibling| async move {
                            store.marker_state(&sibling).await
                        })
                        .await?
                    }
                    None => false,
                };
                Ok(ReaderEvidence {
                    state,
                    staged_committed,
                })
            })
            .await?;
        Ok(Committed::new(
            resolve_for_reader(key, &raw, evidence).cloned(),
        ))
    }
}

/// Reads sibling certificates through the caller's marker decoder.
pub(crate) fn sibling_committed<'a, E, F, Fut>(
    collection: &'a CollectionId,
    marker: &'a EventMarker,
    read: F,
) -> impl Future<Output = Result<bool, E>> + Send + use<'a, E, F, Fut>
where
    F: Fn(CollectionId) -> Fut + Send,
    Fut: Future<Output = Result<MarkerState, E>> + Send,
{
    stream::iter(
        marker.touched().iter().filter(move |(kind, name)| {
            *kind != collection.state_type() || name != collection.name()
        }),
    )
    .map(move |(kind, name)| {
        let state = read(CollectionId::new(
            collection.state_key().clone(),
            *kind,
            name.clone(),
        ));
        cooperative(async move {
            Ok(state
                .await?
                .committed
                .is_some_and(|evidence| evidence.certifies(marker)))
        })
    })
    .buffer_unordered(marker.touched().len().max(1))
    .try_fold(false, |any, committed| async move { Ok(any || committed) })
}

/// Applies the admission decision to all cells that still belong to this
/// marker. The marker bounds cell reads and supplies the frozen clear
/// survivors.
pub(crate) async fn resolve_event_marker<S: CellStore>(
    store: &S,
    collection: &CollectionRef,
    marker: &EventMarker,
    decision: CommitDecision,
) -> Result<(), S::Error> {
    let writes = remaining_writes(store, collection, marker).await?;
    match decision {
        CommitDecision::Committed => store.commit_provisional(collection, marker, &writes).await,
        CommitDecision::NotCommitted => store.abort_provisional(collection, &writes).await,
    }
}

/// Only a matching commit permits missing provisional cells during a split
/// promote.
pub(crate) async fn finish_stage<S: CellStore>(
    store: &S,
    state: StateKey,
    (id, names): &(StageId, Arc<[(StateType, StateName)]>),
    all_missing: bool,
) -> Result<(), StateAccessError> {
    let incomplete = || StateAccessError::Store {
        message: format!("Incomplete state for send stage {id:?}"),
        category: ErrorCategory::Transient,
    };
    if names.is_empty() {
        return Err(incomplete());
    }
    stream::iter(names.iter().map(Ok))
        .try_for_each_concurrent(STATE_FANOUT_CONCURRENCY, |(kind, name)| {
            let collection =
                CollectionRef::new(CollectionId::new(state.clone(), *kind, name.clone()), None);
            async move {
                let markers = store
                    .marker_state(collection.id())
                    .await
                    .map_err(|e| StateAccessError::store(&e))?;
                // The decision follows staging. Only promotion can remove that
                // stage before a later commit replaces its marker.
                if all_missing
                    && markers
                        .committed
                        .as_ref()
                        .is_some_and(|c| c.stage != *id || c.touched == *names)
                    && markers.staged.as_ref().is_none_or(|m| m.stage() != *id)
                {
                    return Ok(());
                }
                let committed = markers
                    .committed
                    .is_some_and(|c| c.stage == *id && c.touched == *names);
                let Some(marker) = markers.staged else {
                    return committed.then_some(()).ok_or_else(incomplete);
                };
                if marker.stage() != *id || marker.touched() != &**names {
                    return Err(incomplete());
                }
                let writes = remaining_writes(store, &collection, &marker)
                    .await
                    .map_err(|e| StateAccessError::store(&e))?;
                if !committed && writes.len() != marker.staged().len() {
                    return Err(incomplete());
                }
                store
                    .commit_provisional(&collection, &marker, &writes)
                    .await
                    .map_err(|e| StateAccessError::store(&e))
            }
        })
        .await
}

async fn remaining_writes<S: CellStore>(
    store: &S,
    collection: &CollectionRef,
    marker: &EventMarker,
) -> Result<Vec<(CellKey, ProvisionalWrite)>, S::Error> {
    // Read each section in bounded batches.
    let reads = stream::iter(section_batches(marker.staged()))
        .map(|(section, batch)| async move {
            let survivors = store
                .provisional_many(collection.id(), section, &batch)
                .await?;
            Ok::<CellBuffer<(CellKey, ProvisionalCell)>, S::Error>(
                survivors
                    .into_iter()
                    .map(|(coordinate, provisional)| {
                        (
                            CellKey {
                                section,
                                coordinate,
                            },
                            provisional,
                        )
                    })
                    .collect(),
            )
        })
        .buffered(SHARD_FANOUT_CONCURRENCY)
        .try_collect::<Vec<_>>();

    let rebuilt = reads.await?;

    // Keep only cells that still belong to this event.
    let mut writes: Vec<(CellKey, ProvisionalWrite)> = Vec::with_capacity(marker.staged().len());
    for (cell, provisional) in rebuilt.into_iter().flatten() {
        if provisional.event() == marker.event() {
            // A resolved decision site: `Committed::new` is legal here.
            writes.push((
                cell,
                ProvisionalWrite::new(
                    provisional.data().cloned(),
                    Committed::new(provisional.prev().cloned()),
                    provisional.event(),
                ),
            ));
        }
    }
    Ok(writes)
}

/// An owner read failed in the store.
#[derive(Debug, Error)]
pub enum ResolveCellError<StoreErr>
where
    StoreErr: Error + 'static,
{
    /// The cell store operation failed.
    #[error("keyed-state cell store failed: {0:#}")]
    Store(StoreErr),
}

impl<StoreErr> ClassifyError for ResolveCellError<StoreErr>
where
    StoreErr: ClassifyError + Error + 'static,
{
    fn classify_error(&self) -> ErrorCategory {
        match self {
            Self::Store(error) => error.classify_error(),
        }
    }
}
