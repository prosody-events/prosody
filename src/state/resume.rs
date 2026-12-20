//! Finishes the decided stage of a run from durable evidence.
//!
//! A batch [`Decision`](crate::decision::Decision) names the stage id of each
//! run that changed keyed state. After the decision write, the stage must
//! commit, even when no collection has committed yet. A new owner finishes
//! the promote from the marker rows and the provisional cells of that exact
//! stage id. It never restores a decided stage and never runs a handler
//! again. A Committed row of another stage, also of the same input, never
//! shows that the decided stage finished.

use super::cell::ProvisionalWrite;
use super::cell_key::CellKey;
use super::identity::{CollectionId, CollectionRef, StateKey, StateName};
use super::marker::{EventMarker, MarkerState, StageId};
use super::registry::CollectionDefRegistry;
use super::resolve::marker_cells;
use super::store::CellStore;
use super::{EventRef, STATE_FANOUT_CONCURRENCY};
use crate::SegmentId;
use crate::decision::{Run, Source, Stage};
use crate::error::{ClassifyError, ErrorCategory};
use futures::stream::{self, StreamExt, TryStreamExt};
use std::error::Error;
use std::future::ready;
use thiserror::Error;
use tokio::task::coop::cooperative;

/// The promotes that remain for the decided stage of one run.
///
/// [`Self::inspect`] builds it from one durable read of each collection and
/// changes nothing. [`Self::finish`] applies it. A repeat of either is safe,
/// so a crash at any point leaves state that a later inspection resumes.
pub(crate) struct DecidedStage {
    pending: Vec<Pending>,
}

/// One collection whose promote did not finish.
struct Pending {
    collection: CollectionRef,
    /// The Staged row of the decided stage.
    marker: EventMarker,
    /// The listed cells that are still provisional, as inspection read them.
    writes: Vec<(CellKey, ProvisionalWrite)>,
}

/// What the marker rows of one collection show about the decided stage.
enum Progress {
    /// Only the Staged row names the stage, so no promote started. Every
    /// listed cell must still hold its provisional value.
    Staged(EventMarker),
    /// Both rows name the stage, so a promote started. The promote resolved
    /// some listed cells already.
    Promoting(EventMarker),
    /// Only the Committed row names the stage, so the promote finished.
    Finished,
}

impl DecidedStage {
    /// Reads the markers of each collection of the stage of `run` and
    /// classifies them by the exact stage id. A collection with only a
    /// Staged row must still hold every listed cell as a provisional value of
    /// the event of the run. One read of each cell serves this check and the
    /// promote. A clean run has nothing to finish and reads nothing.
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
    ) -> Result<Self, ResumeError<S::Error>> {
        let Stage::Staged { id, collections } = &run.stage else {
            return Ok(Self {
                pending: Vec::new(),
            });
        };
        let key = StateKey::new(segment_id, run.key.clone());
        let event = staged_event(&run.source);

        // Indices keep the closure free of a higher-ranked borrow.
        let pending = stream::iter(0..collections.len())
            .map(|index| {
                let (kind, name) = &collections[index];
                let collection = CollectionRef::new(
                    CollectionId::new(key.clone(), *kind, name.clone()),
                    registry.ttl_for(*kind, name),
                );
                cooperative(inspect_collection(store, collection, *id, event))
            })
            .buffer_unordered(STATE_FANOUT_CONCURRENCY)
            .try_filter_map(|pending| ready(Ok(pending)))
            .try_collect()
            .await?;
        Ok(Self { pending })
    }

    /// Promotes each collection that the inspection found unfinished. The
    /// promote writes the Committed row, resolves the remaining cells and
    /// clears, and deletes the Staged row last. Every collection runs to its
    /// end, also after another collection fails.
    ///
    /// # Errors
    ///
    /// Returns the first store error. A repeat of this call is safe.
    pub(crate) async fn finish<S: CellStore>(&self, store: &S) -> Result<(), S::Error> {
        stream::iter(&self.pending)
            .map(|pending| {
                cooperative(store.commit_provisional(
                    &pending.collection,
                    &pending.marker,
                    &pending.writes,
                ))
            })
            .buffer_unordered(STATE_FANOUT_CONCURRENCY)
            .fold(Ok(()), |result, next| ready(result.and(next)))
            .await
    }
}

/// Inspects one collection. Returns `None` when its promote finished.
async fn inspect_collection<S: CellStore>(
    store: &S,
    collection: CollectionRef,
    stage: StageId,
    event: EventRef,
) -> Result<Option<Pending>, ResumeError<S::Error>> {
    let stopped = |stop| ResumeError::Stopped {
        collection: collection.id().name().clone(),
        stop,
    };
    let rows = store
        .marker_state(collection.id())
        .await
        .map_err(ResumeError::Store)?;
    let (marker, promoting) = match progress(rows, stage, event).map_err(stopped)? {
        Progress::Staged(marker) => (marker, false),
        Progress::Promoting(marker) => (marker, true),
        Progress::Finished => return Ok(None),
    };

    let writes = marker_cells(store, collection.id(), &marker)
        .await
        .map_err(ResumeError::Store)?;
    // The reads keep the ascending marker order, so a binary search finds
    // each listed cell that still holds a provisional value of the event.
    if !promoting
        && let Some(missing) = marker
            .staged()
            .iter()
            .find(|cell| writes.binary_search_by(|(read, _)| read.cmp(cell)).is_err())
    {
        return Err(stopped(Stop::Cell(missing.clone())));
    }
    Ok(Some(Pending {
        collection,
        marker,
        writes,
    }))
}

/// Classifies the marker rows of one collection by the exact `stage` id. A
/// Staged row of another stage beside a Committed row of the decided stage
/// is later residue, which admission owns.
fn progress(rows: MarkerState, stage: StageId, event: EventRef) -> Result<Progress, Stop> {
    let committed = rows.committed.filter(|marker| marker.stage == stage);
    match (rows.staged, committed) {
        (Some(staged), committed) if staged.stage() == stage => {
            same_event(staged.event(), event)?;
            Ok(match committed {
                Some(_) => Progress::Promoting(staged),
                None => Progress::Staged(staged),
            })
        }
        (_, Some(committed)) => {
            same_event(committed.event, event)?;
            Ok(Progress::Finished)
        }
        (Some(other), None) => Err(Stop::Conflict(other.stage())),
        (None, None) => Err(Stop::Missing),
    }
}

/// Requires that a marker of the decided stage names the event of its run.
fn same_event(found: EventRef, expected: EventRef) -> Result<(), Stop> {
    if found == expected {
        Ok(())
    } else {
        Err(Stop::Event(found))
    }
}

/// The event that the stage of a run names. A message run names its first
/// message. A timer run names the timer that fired, also after a reload.
fn staged_event(source: &Source) -> EventRef {
    match source {
        Source::Messages { head, .. } => EventRef::Message {
            dedup_id: head.into_uuid(),
        },
        Source::Timer { fired, .. } => EventRef::Timer(*fired),
    }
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
    /// A marker row of the decided stage names another event.
    #[error("a marker row of the decided stage names the other event {0:?}")]
    Event(EventRef),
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
