//! A collection stores two marker rows. `Staged` lists the residue: the
//! provisional cells that an attempt staged and that no promote or restore
//! resolved.
//! `Committed` carries positive commit evidence. Only a promote writes
//! new evidence. Before admission restores a stage, it writes again the
//! evidence that it read.
//!
//! The frozen payload lists staged coordinates, clear survivors, and touched
//! collections. Version 2 adds touched collections, the shared evidence TTL,
//! the dedup id, and the stage id.
//! The row's version column selects the format; the payload has no version
//! byte.
//!
//! Staged uses the collection TTL. Committed uses the finite dedup TTL.
//!
//! The stage write captures the staged list and survivor lists; admission never
//! derives them again. These lists contain coordinates, never values.
//! The event marker is distinct from the dedup commit marker and the in-RAM
//! dirty clear marker. Always use the qualified name.

use super::cell::ProvisionalWrite;
use super::cell_key::{CellKey, Coordinate, Section};
use super::event_ref::EventRef;
use super::identity::{StateName, StateType};
use crate::state::cell_key::CellRef;
use crate::timers::duration::CompactDuration;
use bytes::Bytes;
use std::sync::Arc;
use uuid::Uuid;

mod payload;
mod run;
mod stage;
#[cfg(test)]
mod tests;

pub use payload::MarkerPayloadError;
pub(in crate::state) use payload::{
    decode_marker_payload, encode_committed_payload, encode_marker_payload,
};
pub use run::{LaterIds, LaterIdsError};
pub(crate) use stage::FrozenStage;
pub use stage::ProvisionalStage;

/// Identifies one attempt's stage across all collections of that attempt.
/// A Committed row certifies a Staged row exactly when their stage ids match.
/// The event and the touched list play no part in the match. Each attempt
/// creates its own id, so a Committed row certifies only its own attempt.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct StageId(Uuid);

impl StageId {
    pub(crate) fn new() -> Self {
        Self(Uuid::new_v4())
    }

    /// The id that a durable payload stores.
    pub(crate) fn from_uuid(id: Uuid) -> Self {
        Self(id)
    }

    /// The id as a durable payload stores it.
    pub(crate) fn as_uuid(self) -> Uuid {
        self.0
    }

    /// The event of a checkpoint's stage. Its id is this fresh stage id, so it
    /// names no message, and admission never retires the current event for
    /// it.
    pub(crate) fn event(self) -> EventRef {
        EventRef::Message { dedup_id: self.0 }
    }
}

/// The two addresses in a collection's marker slice.
///
/// A Committed row certifies residue through its [`StageId`].
/// A promote writes this row before any destructive promote chunk.
#[derive(Clone, Copy, Debug)]
pub(crate) enum MarkerRow {
    Staged,
    Committed,
}

impl MarkerRow {
    /// The Staged address is the marker address that prosody 0.6.0 writes, so
    /// its residue decodes in place. Committed takes the next coordinate.
    pub(crate) fn coordinate(self) -> &'static [u8] {
        match self {
            Self::Staged => &[],
            Self::Committed => &[1],
        }
    }
}

/// One durable read of a collection's marker slice.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MarkerState {
    pub(crate) staged: Option<EventMarker>,
    pub(crate) committed: Option<CommittedMarker>,
}

/// Commit evidence retains the discovery path after Staged disappears.
/// This value cannot carry staged cells or section clears.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct CommittedMarker {
    pub(crate) stage: StageId,
    pub(crate) event: EventRef,
    pub(crate) dedup: Option<Uuid>,
    pub(crate) touched: Arc<[(StateType, StateName)]>,
    /// The event's [`LaterIds`].
    pub(crate) run: LaterIds,
}

impl CommittedMarker {
    pub(crate) fn certifies(&self, marker: &EventMarker) -> bool {
        self.stage == marker.stage()
    }

    /// The marker that writes this evidence again, for `evidence_ttl`.
    pub(crate) fn evidence_marker(&self, evidence_ttl: CompactDuration) -> EventMarker {
        EventMarker::from_parts(EventMarkerData {
            version: MarkerVersion::V2,
            stage: self.stage,
            event: self.event,
            staged: Vec::new(),
            clears: Vec::new(),
            touched: Arc::clone(&self.touched),
            evidence_ttl,
            dedup: self.dedup,
            run: self.run.clone(),
        })
    }
}

impl From<&EventMarker> for CommittedMarker {
    fn from(marker: &EventMarker) -> Self {
        Self {
            stage: marker.stage(),
            event: marker.event(),
            dedup: marker.dedup(),
            touched: marker.inner.touched.clone(),
            run: marker.inner.run.clone(),
        }
    }
}

/// Evidence retained for one external read or scan.
/// The local committed event and evidence for the staged event can both exist,
/// so the flag does not select an alternative state.
#[derive(Default)]
pub(crate) struct ReaderEvidence {
    /// The collection's own Staged and Committed rows.
    pub(crate) state: MarkerState,
    /// A sibling collection holds Committed for the same stage.
    pub(crate) staged_committed: bool,
}

impl ReaderEvidence {
    /// Whether a reader takes the staged data of the provisional `cell` of
    /// `event`. It does so only when a certified Staged row of the event lists
    /// the cell. A late stage write of an earlier attempt can name the same
    /// event. The certified Staged row does not list its cell. So the reader
    /// projects the committed value.
    pub(crate) fn accepts(&self, cell: CellRef<'_>, event: EventRef) -> bool {
        self.certified()
            .is_some_and(|staged| staged.event() == event && staged.lists(cell))
    }

    /// Whether `cell` survives the clears of the certified Staged row.
    pub(crate) fn survives(&self, cell: CellRef<'_>) -> bool {
        self.certified().is_none_or(|marker| {
            marker
                .clears()
                .iter()
                .filter(|clear| clear.section() == cell.section)
                .all(|clear| {
                    clear
                        .survivors()
                        .binary_search_by(|coordinate| coordinate.as_bytes().cmp(cell.coordinate))
                        .is_ok()
                })
        })
    }

    /// The Staged row, when the Committed row of this collection, or of
    /// another collection of the same stage, certifies it.
    fn certified(&self) -> Option<&EventMarker> {
        self.state.staged.as_ref().filter(|staged| {
            self.staged_committed
                || self
                    .state
                    .committed
                    .as_ref()
                    .is_some_and(|marker| marker.certifies(staged))
        })
    }
}

/// The format selected by the staged row's version column.
/// A future payload version must ship with a new `SegmentVersion`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MarkerVersion {
    V1,
    V2,
}

impl From<MarkerVersion> for i32 {
    fn from(version: MarkerVersion) -> Self {
        match version {
            MarkerVersion::V1 => 1,
            MarkerVersion::V2 => 2,
        }
    }
}

impl TryFrom<i32> for MarkerVersion {
    type Error = MarkerPayloadError;

    fn try_from(value: i32) -> Result<Self, Self::Error> {
        match value {
            1 => Ok(Self::V1),
            2 => Ok(Self::V2),
            _ => Err(MarkerPayloadError::Version(value)),
        }
    }
}

/// One cleared section paired with its **frozen survivor list**: the
/// coordinates that outlive the clear (the section's post-clear `Set` cells).
///
/// The survivor list is derived once, at stage time, by
/// [`SectionClear::frozen`] and thereafter replayed verbatim — never recomputed
/// from whatever cells are still provisional at resolve time. A repeated
/// promote therefore applies the same clear.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SectionClear {
    section: Section,
    survivors: Vec<Coordinate>,
}

impl SectionClear {
    /// Freezes the ascending coordinates of `section`'s staged cells with
    /// present data. The session's stage derives survivors from its staged
    /// record. The stage stores them unchanged; settle and admission
    /// replay them unchanged.
    #[must_use]
    pub(in crate::state) fn frozen(
        section: Section,
        staged: &[(CellKey, ProvisionalWrite)],
    ) -> Self {
        Self::from_survivors(
            section,
            staged
                .iter()
                .filter(|(cell, write)| cell.section == section && write.data().is_some())
                .map(|(cell, _)| cell.coordinate.clone())
                .collect(),
        )
    }

    /// [`Self::frozen`]'s resolved-shape twin for the direct-apply paths
    /// (the `ReadUncommitted` stage of an attempt stage or a checkpoint): survivors are
    /// the section's present-data resolved cells. Shares the survivor
    /// definition with `frozen` — only the input shape differs.
    #[must_use]
    pub(in crate::state) fn frozen_resolved(
        section: Section,
        cells: &[(CellKey, Option<Bytes>)],
    ) -> Self {
        Self::from_survivors(
            section,
            cells
                .iter()
                .filter(|(cell, data)| cell.section == section && data.is_some())
                .map(|(cell, _)| cell.coordinate.clone())
                .collect(),
        )
    }

    /// The shared survivor-definition tail: ascending, deduped.
    fn from_survivors(section: Section, mut survivors: Vec<Coordinate>) -> Self {
        sort_distinct(&mut survivors);
        Self { section, survivors }
    }

    /// The cleared section.
    #[must_use]
    pub fn section(&self) -> Section {
        self.section
    }

    /// The frozen survivor coordinates, ascending.
    #[must_use]
    pub fn survivors(&self) -> &[Coordinate] {
        &self.survivors
    }
}

/// The unsettled event marker for one collection: the owning event, its full
/// staged coordinate set, and each cleared section's frozen survivors.
///
/// See the module docs for the invariants it carries. Only the state module
/// constructs one: the stage path freezes it, and admission decodes it from
/// its Staged row. Clones share one immutable payload.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EventMarker {
    inner: Arc<EventMarkerData>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct EventMarkerData {
    version: MarkerVersion,
    stage: StageId,
    event: EventRef,
    staged: Vec<CellKey>,
    clears: Vec<SectionClear>,
    /// The event's dirty `ReadCommitted` collections at stage time, sorted and
    /// unique. A collection that stages nothing stays listed; a reader
    /// finds no Committed row there and moves on.
    touched: Arc<[(StateType, StateName)]>,
    evidence_ttl: CompactDuration,
    dedup: Option<Uuid>,
    run: LaterIds,
}

impl EventMarker {
    /// Freezes the marker for `event` from its staged cells and cleared
    /// sections. The staged coordinate list is sorted by `(section,
    /// coordinate)` for a deterministic payload. An event stages each cell at
    /// most once, so the list is distinct without a dedup.
    #[must_use]
    pub(in crate::state) fn frozen(
        event: EventRef,
        staged: &[(CellKey, ProvisionalWrite)],
        clears: Vec<SectionClear>,
        evidence: &EventEvidence,
    ) -> Self {
        let mut coordinates: Vec<CellKey> = staged.iter().map(|(cell, _)| cell.clone()).collect();
        coordinates.sort_unstable();
        Self::from_parts(EventMarkerData {
            version: MarkerVersion::V2,
            stage: evidence.stage,
            event,
            staged: coordinates,
            clears,
            touched: Arc::clone(&evidence.touched),
            evidence_ttl: evidence.evidence_ttl,
            dedup: evidence.dedup,
            run: evidence.run.clone(),
        })
    }

    fn from_parts(data: EventMarkerData) -> Self {
        Self {
            inner: Arc::new(data),
        }
    }

    pub(crate) fn stage(&self) -> StageId {
        self.inner.stage
    }

    /// The durable format selects the commit rule for old residue.
    pub(crate) fn version(&self) -> MarkerVersion {
        self.inner.version
    }

    /// Supplies current retention before admission promotes a legacy stage.
    pub(crate) fn for_admission(&self, dedup_ttl: CompactDuration) -> Self {
        if self.version() == MarkerVersion::V1 {
            Self::from_parts(EventMarkerData {
                evidence_ttl: dedup_ttl,
                ..(*self.inner).clone()
            })
        } else {
            self.clone()
        }
    }

    /// The dedup row to record after the promote.
    pub(crate) fn dedup(&self) -> Option<Uuid> {
        self.inner.dedup
    }

    /// The event's [`LaterIds`].
    pub(crate) fn run(&self) -> &LaterIds {
        &self.inner.run
    }

    /// This marker with the later ids that its row stores beside the payload.
    pub(in crate::state) fn with_run(mut self, run: LaterIds) -> Self {
        Arc::make_mut(&mut self.inner).run = run;
        self
    }

    /// The owning event.
    #[must_use]
    pub fn event(&self) -> EventRef {
        self.inner.event
    }

    /// The event's full staged coordinate set, ascending.
    #[must_use]
    pub fn staged(&self) -> &[CellKey] {
        &self.inner.staged
    }

    /// Whether this stage wrote `cell`.
    pub(crate) fn lists(&self, cell: CellRef<'_>) -> bool {
        self.inner
            .staged
            .binary_search_by(|staged| staged.as_ref().cmp(&cell))
            .is_ok()
    }

    /// Each cleared section with its frozen survivors.
    #[must_use]
    pub fn clears(&self) -> &[SectionClear] {
        &self.inner.clears
    }

    /// The event's touched `ReadCommitted` collections, sorted and unique.
    pub(crate) fn touched(&self) -> &[(StateType, StateName)] {
        &self.inner.touched
    }

    /// The finite retention for committed evidence.
    pub(crate) fn evidence_ttl(&self) -> CompactDuration {
        self.inner.evidence_ttl
    }
}

/// Fields shared by all collection stages of one attempt.
/// Committed evidence uses the finite dedup TTL, regardless of collection TTLs.
/// Interrupted settlement leaves the source uncommitted, so redelivery runs
/// admission. The dedup TTL bounds that redelivery window.
/// Evidence precedes the dedup row. Admission records the dedup id of retained
/// evidence without a dedup row. A restore can write the evidence again for a
/// full TTL, so the id can stay recorded for longer than one dedup TTL.
pub(crate) struct EventEvidence {
    pub(crate) stage: StageId,
    pub(crate) touched: Arc<[(StateType, StateName)]>,
    pub(crate) evidence_ttl: CompactDuration,
    pub(crate) dedup: Option<Uuid>,
    pub(crate) run: LaterIds,
}

/// Sorts `items` ascending and removes duplicates. A sorted input costs one
/// linear pass.
fn sort_distinct<T: Ord>(items: &mut Vec<T>) {
    items.sort_unstable();
    items.dedup();
}
