//! Shared test doubles and fixture constructors for the keyed-state suites
//! and the consumer tests that mount them. The backend-generic suite
//! runners and their trace types stay in `cell_suite`/`collection_suite`/
//! `identity_suite`; this module holds the standalone doubles they don't own.

use crate::consumer::middleware::deduplication::DeduplicationStore;
use crate::error::{ClassifyError, ErrorCategory, RetryAlert};
use crate::state::access::StateAccessError;
use crate::state::backend::AdmissionChecks;
use crate::state::cell::{Committed, Presence, Projection, ProvisionalCell, ProvisionalWrite};
use crate::state::cell_key::{CellKey, Coordinate, Scan, Section};
use crate::state::descriptor::CellResolver;
use crate::state::erased::StateCursor;
use crate::state::marker::{
    EventEvidence, EventMarker, LaterIds, ProvisionalStage, SectionClear, StageId,
};
use crate::state::memory::MemoryPublicationStore;
use crate::state::memory::{MemoryCellStore, MemoryCells};
use crate::state::publication::{PublicationRows, PublicationStore, StatePublication};
use crate::state::session::sealed::{Staged, StateLifecycle};
use crate::state::session::{StageResult, StageStatus};
use crate::state::store::{
    CacheBatch, CellBackend, CellBuffer, CellRead, CellStore, CoordinateBatch, Durable,
    provisional_point_loop,
};
use crate::state::{CollectionId, CollectionRef, EventRef, StateKey, StateName, StateType};
use crate::subsystem::SubsystemName;
use crate::timers::duration::CompactDuration;
use bytes::Bytes;
use color_eyre::eyre::{Result, bail, ensure, eyre};
use futures::stream::{self, Stream};
use parking_lot::Mutex;
use quickcheck::{Arbitrary, Gen};
use serde_json::Value;
use std::convert::Infallible;
use std::future::{Future, ready};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use thiserror::Error;
use tokio::sync::{Notify, Semaphore};
use uuid::Uuid;

mod reader;
pub(crate) use reader::reader_residue;
mod counting;
mod holding;
mod publication;
mod session;
mod ttl;
mod unavailable;

pub(crate) use counting::{CountProjection, CountingCellStore, CountingResolver, ResolveCounter};
pub(crate) use holding::{Hold, HoldingCellStore, Holds};
pub(crate) use publication::{ParkedRead, ScriptedPublicationStore};
pub(crate) use session::{SessionOver, session_over};
pub(crate) use ttl::TtlStub;
pub use unavailable::UnavailableState;

pub(crate) use crate::consumer::middleware::deduplication::memory::MemoryDeduplicationStore;

/// A collection identity over a fresh v4 segment per call.
///
/// This is the row-isolation mechanism for suites sharing a process-wide
/// store (the shared fjall test database, the shared `prosody_test`
/// keyspace): distinct segments keep rows disjoint even under parallel test
/// threads. Never substitute a fixed id here — use [`fixed_collection`] when
/// determinism, not isolation, is the point.
pub(crate) fn fresh_collection(name: &str) -> Result<CollectionId> {
    Ok(CollectionId::new(
        StateKey::new(Uuid::new_v4(), Arc::from("user-1")),
        StateType::Application,
        StateName::try_new(name)?,
    ))
}

/// A short coordinate over a tiny null-prone byte alphabet, so a codec is
/// exercised at the empty coordinate and at coordinates containing the bytes a
/// length-delimited scheme might mishandle.
pub(crate) fn arb_coordinate(g: &mut Gen) -> Coordinate {
    const ALPHABET: [u8; 3] = [0x00, 0x01, 0xFF];
    let len = usize::arbitrary(g) % 4;
    let bytes: Vec<u8> = (0..len)
        .map(|_| g.choose(&ALPHABET).copied().unwrap_or(0))
        .collect();
    Coordinate::from_bytes(bytes)
}

/// The single [`CoordinateBatch`] over `coords`. Every batch test's read list
/// is `≤ CELL_BATCH`, so `chunks` yields exactly one batch; each coordinate is
/// one byte at [`Section`]-0 (matching `cell_at`/`batch_cell`).
pub(crate) fn batch_of(coords: impl IntoIterator<Item = u8>) -> Result<CoordinateBatch> {
    CoordinateBatch::chunks(coords.into_iter().map(|b| Coordinate::from_bytes(vec![b])))
        .next()
        .ok_or_else(|| eyre!("a non-empty coordinate list must yield one batch"))
}

/// A message event with the deterministic dedup id `Uuid::from_u128(n)`.
/// Callers that need the id back recompute it from `n`.
pub(crate) fn probe(n: u128) -> EventRef {
    EventRef::Message {
        dedup_id: Uuid::from_u128(n),
    }
}

/// Checks durable cells and marker state after a complete settlement.
/// Raw reads also detect clears-only residue, which has no provisional cells.
/// Do not call this after an interrupted settlement; admission owns that
/// residue.
pub(crate) async fn assert_no_settlement_residue(
    cells: &MemoryCells,
    id: &CollectionId,
) -> Result<()> {
    if !cells.provisional_coordinates(id).await.is_empty() {
        bail!("settlement left a provisional cell unsettled");
    }
    if cells.unsettled_marker_of(id).await.is_some() {
        bail!("settlement left an event marker unsettled");
    }
    Ok(())
}

/// Stages the session and returns the stage result that the attempt stage stored. The
/// status of the attempt stage must match the stored result.
pub(crate) async fn stage_one_attempt<L: StateLifecycle>(
    session: &L,
) -> Result<StageResult<L::Cell, L::Checks>> {
    let status = session.stage_attempt(LaterIds::default()).await;
    let permit = session.close_state().await;
    let stage = session
        .take_stage(&permit)
        .ok_or_else(|| eyre!("the attempt stage stored no stage result"))?;
    let expected = match stage {
        StageResult::Clean(_) | StageResult::Staged(_) => StageStatus::Ready,
        StageResult::Rejected(_) => StageStatus::Rejected,
        StageResult::Abandoned => StageStatus::Abandoned,
    };
    ensure!(
        status == expected,
        "the attempt stage returned status {status:?}, but its result has status {expected:?}"
    );
    Ok(stage)
}

/// Promotes `staged` with no shutdown, and fails when the promote does not
/// finish.
pub(crate) async fn promote_fully<S: CellStore, K: AdmissionChecks>(
    staged: Staged<S, K>,
) -> Result<()> {
    let promoted = staged.promote(&RetryAlert::default(), || false).await;
    ensure!(promoted.is_some(), "promote incomplete on a healthy store");
    Ok(())
}

mod admission;
pub(crate) use admission::{
    admit_collection, admit_registered, run_admit_soundness, seed_commit_evidence, write_evidence,
};

mod inspection;
pub(crate) use inspection::StageInspection;

/// Pairs test writes with a marker that must list every write.
pub(crate) fn listed<'a>(
    marker: &'a EventMarker,
    writes: &'a [(CellKey, ProvisionalWrite)],
) -> Result<ProvisionalStage<'a>> {
    ProvisionalStage::listed(marker, writes)
        .ok_or_else(|| eyre!("the marker must list every staged write"))
}

/// The marker's evidence with no staged cells and no clears.
pub(crate) fn evidence_only(marker: &EventMarker) -> EventMarker {
    EventMarker::frozen(
        marker.event(),
        &[],
        Vec::new(),
        &EventEvidence {
            stage: marker.stage(),
            touched: marker.touched().into(),
            evidence_ttl: marker.evidence_ttl(),
            dedup: marker.dedup(),
            run: marker.run().clone(),
        },
    )
}

/// Creates one hour of evidence for a new test attempt.
pub(crate) fn evidence(
    touched: Arc<[(StateType, StateName)]>,
    dedup: Option<Uuid>,
) -> EventEvidence {
    EventEvidence {
        stage: StageId::new(),
        touched,
        evidence_ttl: CompactDuration::new(3600),
        dedup,
        run: LaterIds::default(),
    }
}

/// Collects an erased cursor and propagates each read error.
pub(crate) async fn drain_cursor<T>(cursor: &StateCursor<T>) -> Result<Vec<T>> {
    let mut items = Vec::new();
    while let Some(item) = cursor.next().await? {
        items.push(item);
    }
    Ok(items)
}
