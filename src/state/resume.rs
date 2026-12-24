//! Finishes the decided stage of a run from durable evidence.
//!
//! A batch [`Decision`](crate::decision::Decision) names the stage id of each
//! run that changed keyed state. After the decision write, the stage must
//! commit, even when no collection has committed yet. A new owner finishes
//! the promote from the marker rows and the provisional cells of that exact
//! stage id. It never restores a decided stage and never runs a handler
//! again. A Committed row of another stage, also of the same input, never
//! shows that the decided stage finished.

use super::STATE_FANOUT_CONCURRENCY;
use super::cell::ProvisionalWrite;
use super::cell_key::CellKey;
use super::fanout::CollectionBudget;
use super::identity::{CollectionId, CollectionRef, StateKey, StateName};
use super::marker::{EventMarker, StageId};
use super::registry::CollectionDefRegistry;
use super::resolve::marker_cells;
use super::store::CellStore;
use crate::SegmentId;
use crate::decision::{Run, Stage};
use crate::error::{ClassifyError, ErrorCategory};
use futures::stream::{self, StreamExt, TryStreamExt};
use std::error::Error;
use std::future::{Future, ready};
use thiserror::Error;

/// The promotes that remain for the decided stage of one run.
///
/// [`Self::inspect`] builds it from one durable read of each collection and
/// changes nothing. [`Self::finish`] applies it. A repeat of either is safe,
/// so a crash at any point leaves state that a later inspection resumes.
pub(crate) struct DecidedStage {
    pending: Vec<Pending>,
    budget: CollectionBudget,
}

/// One collection whose promote did not finish.
struct Pending {
    collection: CollectionRef,
    /// The Staged row of the decided stage.
    marker: EventMarker,
    /// The listed cells that are still provisional, as inspection read them.
    writes: Vec<(CellKey, ProvisionalWrite)>,
}

/// Only a batch with no surviving records can have retired before a
/// later update replaced its markers.
#[derive(Clone, Copy)]
pub(crate) enum Intent {
    Resend,
    Retire,
}

impl DecidedStage {
    /// Reads the markers of each collection of the stage of `run` and
    /// classifies them by the exact stage id. A clean run reads nothing.
    ///
    /// The stage id is unique for each attempt, so it alone identifies the
    /// stage. A checkpoint stage names its own stage id as its event, not the
    /// message of the run.
    ///
    /// # Errors
    ///
    /// Returns [`ResumeError::Store`] when a read fails, and
    /// [`ResumeError::Stopped`] when the durable state contradicts the
    /// decision.
    pub(crate) async fn inspect<S: CellStore>(
        store: &S,
        registry: &CollectionDefRegistry,
        segment_id: SegmentId,
        run: &Run,
        intent: Intent,
        budget: CollectionBudget,
    ) -> Result<Self, ResumeError<S::Error>> {
        let Stage::Staged { id, collections } = &run.stage else {
            return Ok(Self {
                pending: Vec::new(),
                budget,
            });
        };
        let key = StateKey::new(segment_id, run.key.clone());

        // Indices keep the closure free of a higher-ranked borrow.
        let pending = stream::iter(0..collections.len())
            .map(|index| {
                let (kind, name) = &collections[index];
                let collection = CollectionRef::new(
                    CollectionId::new(key.clone(), *kind, name.clone()),
                    registry.ttl_for(*kind, name),
                );
                budget.run(inspect_collection(store, collection, *id, intent))
            })
            .buffer_unordered(STATE_FANOUT_CONCURRENCY)
            .try_filter_map(|pending| ready(Ok(pending)))
            .try_collect()
            .await?;
        Ok(Self { pending, budget })
    }

    /// Promotes each collection that the inspection found unfinished. The
    /// promote writes the Committed row, resolves the remaining cells and
    /// clears, and deletes the Staged row last. Every collection runs to its
    /// end, also after another collection fails.
    ///
    /// # Errors
    ///
    /// Returns the first store error. A repeat of this call is safe.
    pub(crate) fn finish<'a, S: CellStore>(
        &'a self,
        store: &'a S,
    ) -> impl Future<Output = Result<(), S::Error>> + Send + 'a {
        // The named lifetime keeps the closure free of a higher-ranked borrow,
        // so a caller can prove its own future `Send`.
        stream::iter(&self.pending)
            .map(move |pending: &'a Pending| {
                self.budget.run(store.commit_provisional(
                    &pending.collection,
                    &pending.marker,
                    &pending.writes,
                ))
            })
            .buffer_unordered(STATE_FANOUT_CONCURRENCY)
            .fold(Ok(()), |result, next| ready(result.and(next)))
    }
}

/// Inspects one collection. Returns `None` when its promote finished.
async fn inspect_collection<S: CellStore>(
    store: &S,
    collection: CollectionRef,
    stage: StageId,
    intent: Intent,
) -> Result<Option<Pending>, ResumeError<S::Error>> {
    let stopped = |stop| ResumeError::Stopped {
        collection: collection.id().name().clone(),
        stop,
    };
    let rows = store
        .marker_state(collection.id())
        .await
        .map_err(ResumeError::Store)?;

    // The decision proves that staging finished. Staged has no TTL and
    // promotion removes it last. Committed can expire during an outage.
    let other = rows
        .committed
        .as_ref()
        .is_some_and(|marker| marker.stage != stage);
    let marker = match rows.staged {
        Some(marker) if marker.stage() == stage => marker,
        _ if matches!(intent, Intent::Retire) => return Ok(None),
        _ if !other && rows.committed.is_some() => return Ok(None),
        Some(marker) => return Err(stopped(Stop::Conflict(marker.stage()))),
        None if other => return Err(stopped(Stop::Missing)),
        None => return Ok(None),
    };
    let (writes, foreign) = marker_cells(store, collection.id(), &marker)
        .await
        .map_err(ResumeError::Store)?;
    if let Some(cell) = foreign {
        return Err(stopped(Stop::Cell(cell)));
    }
    // An older commit proves that promotion has not started yet.
    if other
        && writes.len() != marker.staged().len()
        && let Some(missing) = marker
            .staged()
            .iter()
            .find(|cell| writes.binary_search_by(|(key, _)| key.cmp(cell)).is_err())
    {
        return Err(stopped(Stop::Cell(missing.clone())));
    }
    Ok(Some(Pending {
        collection,
        marker,
        writes,
    }))
}

/// Why recovery cannot finish a decided stage in a collection. Recovery
/// never restores the stage and never runs the handler again, so an
/// operator must repair the collection.
#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub(crate) enum Stop {
    /// No marker row names the stage.
    #[error("no marker row names the decided stage")]
    Missing,
    /// The Staged row holds another stage, and no Committed row names the
    /// decided stage.
    #[error("the Staged row holds the other stage {0:?}")]
    Conflict(StageId),
    /// A listed cell does not hold a provisional value of the event.
    #[error("the staged cell {0:?} has no provisional value of the event")]
    Cell(CellKey),
}

/// A decided stage that recovery cannot inspect.
#[derive(Debug, Error)]
pub(crate) enum ResumeError<E: Error + 'static> {
    /// A store read failed.
    #[error("keyed-state cell store failed: {0:#}")]
    Store(E),
    /// The durable state of a collection contradicts the decision.
    #[error("collection {} cannot finish its decided stage: {stop}", collection.as_str())]
    Stopped {
        /// The collection.
        collection: StateName,
        /// The reason.
        stop: Stop,
    },
}

impl<E: ClassifyError + Error + 'static> ClassifyError for ResumeError<E> {
    fn classify_error(&self) -> ErrorCategory {
        match self {
            Self::Store(error) => error.classify_error(),
            Self::Stopped { .. } => ErrorCategory::Permanent,
        }
    }
}
