//! Shared test doubles and fixture constructors for the keyed-state suites
//! and the consumer tests that mount them. The backend-generic suite
//! runners and their trace types stay in `cell_suite`/`collection_suite`/
//! `identity_suite`; this module holds the standalone doubles they don't own.

use crate::batch::{self, HoldGate};
use crate::consumer::middleware::deduplication::DeduplicationStore;
use crate::consumer::middleware::{MarkerWrite, RepinProof};
use crate::error::{ClassifyError, ErrorCategory};
use crate::loader::MemoryLoader;
use crate::state::access::StateAccessError;
use crate::state::cell::{Committed, Presence, Projection, ProvisionalCell, ProvisionalWrite};
use crate::state::cell_key::{CellKey, CellRef, Coordinate, Scan, Section};
use crate::state::collection::{MutationJournal, StateSession, WritableStateSession, sealed};
use crate::state::descriptor::{CellResolver, StructuralIdentity};
use crate::state::erased::StateCursor;
use crate::state::marker::{EventEvidence, EventMarker, ProvisionalStage, SectionClear, StageId};
use crate::state::memory::MemoryPublicationStore;
use crate::state::memory::{MemoryCellStore, MemoryCells};
use crate::state::publication::{PublicationRows, PublicationStore, StatePublication};
use crate::state::registry::CollectionDef;
use crate::state::session::sealed::{MarkerIdentity, StateLifecycle};
use crate::state::session::{
    AttemptEpoch, MessageMarker, OpPermit, SessionGate, StageResult, StageVote,
};
use crate::state::store::{
    Answers, CacheBatch, CellBackend, CellBuffer, CellRead, CellStore, CoordinateBatch, Durable,
    ReadBatch, provisional_point_loop,
};
use crate::state::{
    CollectionId, CollectionRef, EventRef, StateKey, StateName, StateType, StoreOutcome,
};
use crate::subsystem::SubsystemName;
use crate::timers::duration::CompactDuration;
use bytes::Bytes;
use color_eyre::eyre::{Result, bail, ensure, eyre};
use futures::stream::{self, Stream};
use parking_lot::Mutex;
use quickcheck::{Arbitrary, Gen};
use serde_json::Value;
use std::convert::Infallible;
use std::fmt;
use std::future::{Future, ready};
use std::ops::{Deref, DerefMut};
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
mod ttl;

pub(crate) use counting::{CountProjection, CountingCellStore, CountingResolver, ResolveCounter};
pub(crate) use holding::{HoldingCellStore, Holds};
pub(crate) use publication::{ParkedRead, ScriptedPublicationStore};
pub(crate) use ttl::TtlStub;

pub(crate) use crate::consumer::middleware::deduplication::memory::MemoryDeduplicationStore;

/// Stateless session stub: every state op reports
/// [`StateAccessError::Unavailable`] and the lifecycle is inert. Mounted by
/// contexts that carry no keyed state, so a bind against them fails Permanent.
#[derive(Clone)]
pub struct UnavailableState<P> {
    loader: MemoryLoader<P>,
    /// Inert but present: the sealed lifecycle requires a gate accessor.
    gate: Arc<SessionGate>,
    /// The hold gate that a test leaf with batch tables arms.
    hold: Arc<HoldGate>,
    /// The attempt epoch of this stub's view of the hold gate.
    pinned: AttemptEpoch,
    /// The vote that every seal returns.
    vote: StageVote,
}

impl<P> UnavailableState<P>
where
    P: Clone + Send + Sync + 'static,
{
    /// Creates the stateless stub.
    #[must_use]
    pub fn new() -> Self {
        Self {
            loader: MemoryLoader::new(),
            gate: Arc::new(SessionGate::new()),
            hold: Arc::new(HoldGate::default()),
            pinned: AttemptEpoch::INITIAL,
            vote: StageVote::Ready,
        }
    }

    /// A stub of the next attempt epoch on the same hold gate.
    #[must_use]
    pub fn next_attempt(&self) -> Self {
        Self {
            pinned: self.pinned.next(),
            ..self.clone()
        }
    }

    /// The stub whose seals vote `vote`.
    #[must_use]
    pub fn with_vote(self, vote: StageVote) -> Self {
        Self { vote, ..self }
    }
}

impl<P> Default for UnavailableState<P>
where
    P: Clone + Send + Sync + 'static,
{
    fn default() -> Self {
        Self::new()
    }
}

impl<P> fmt::Debug for UnavailableState<P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("UnavailableState")
    }
}

/// The stateless stub's engine. Every command is unreachable by construction:
/// `verify_registration` refuses before any operation can open over the stub.
///
/// `pub` for the same reason `OwnerEngine` is: it is the value of the sealed
/// `Session::Engine` associated type. The test module's own visibility is the
/// seal.
pub struct UnavailableEngine;

/// The stub's write state. `begin_write` always refuses, so one is never built;
/// the type is uninhabited, so it cannot be built any other way either.
pub enum NoWrite {}

impl Deref for NoWrite {
    type Target = ();

    fn deref(&self) -> &() {
        match *self {}
    }
}

impl DerefMut for NoWrite {
    fn deref_mut(&mut self) -> &mut () {
        match *self {}
    }
}

impl<P> sealed::ReadEngine<UnavailableState<P>> for UnavailableEngine
where
    P: Clone + Send + Sync + 'static,
{
    type Plan = ();
    type ReadInner<'a> = ();

    fn verify_registration(
        _session: &UnavailableState<P>,
        _name: &'static str,
        _state_type: StateType,
        _identity: &StructuralIdentity,
    ) -> Result<StateName, StateAccessError> {
        Err(StateAccessError::Unavailable)
    }

    fn collection_def(
        _session: &UnavailableState<P>,
        _state_type: StateType,
        _name: &StateName,
    ) -> CollectionDef {
        // Unreachable: a bind against the stub refuses first. `CollectionDef`'s
        // own defaults keep the engine total.
        CollectionDef::new(None)
    }

    async fn begin_read(_session: &UnavailableState<P>) {}

    fn capture((): &()) {}

    async fn resume(_session: &UnavailableState<P>, (): &()) {}

    fn fence(_session: &UnavailableState<P>) -> Result<(), StateAccessError> {
        Ok(())
    }
}

impl<P, Q: Projection> sealed::Reads<UnavailableState<P>, Q> for UnavailableEngine
where
    P: Clone + Send + Sync + 'static,
{
    fn read_point<'a, 'c>(
        _session: &'a UnavailableState<P>,
        _inner: &'a mut Self::ReadInner<'c>,
        _state_type: StateType,
        _name: &'a StateName,
        _cell: CellRef<'a>,
    ) -> impl Future<Output = Result<Option<Q::Payload>, StateAccessError>> + use<'a, 'c, P, Q>
    {
        ready(Err(StateAccessError::Unavailable))
    }

    fn read_batch<'buf, 'a, 'c>(
        _session: &'a UnavailableState<P>,
        _inner: &'a mut Self::ReadInner<'c>,
        _state_type: StateType,
        _name: &'a StateName,
        _section: Section,
        _batch: &'a ReadBatch<'buf>,
    ) -> impl Future<Output = Result<Answers<Option<Q::Payload>>, StateAccessError>>
    + use<'buf, 'a, 'c, P, Q> {
        ready(Err(StateAccessError::Unavailable))
    }

    fn page<'a>(
        _session: &'a UnavailableState<P>,
        (): &'a (),
        _state_type: StateType,
        _name: &'a StateName,
        _scan: Scan<'a>,
    ) -> impl Stream<Item = Result<(CellKey, Q::Payload), StateAccessError>> + Send + use<'a, P, Q>
    {
        stream::once(async { Err(StateAccessError::Unavailable) })
    }
}

impl<P> sealed::WriteEngine<UnavailableState<P>> for UnavailableEngine
where
    P: Clone + Send + Sync + 'static,
{
    type WriteInner<'a> = NoWrite;

    fn begin_write(
        _session: &UnavailableState<P>,
    ) -> impl Future<Output = Result<NoWrite, StateAccessError>> + use<'_, P> {
        ready(Err(StateAccessError::Unavailable))
    }

    fn validate_write(
        _session: &UnavailableState<P>,
        _inner: &NoWrite,
    ) -> Result<(), StateAccessError> {
        Err(StateAccessError::Unavailable)
    }

    fn apply(
        _session: &UnavailableState<P>,
        _state_type: StateType,
        _name: &StateName,
        _inner: &NoWrite,
        _journal: MutationJournal,
    ) {
    }

    fn commit<'a>(
        _session: &'a UnavailableState<P>,
        _state_type: StateType,
        _name: &'a StateName,
    ) -> impl Future<Output = Result<StoreOutcome, StateAccessError>> + use<'a, P> {
        ready(Err(StateAccessError::Unavailable))
    }

    fn rollback<'a>(
        _session: &'a UnavailableState<P>,
        _state_type: StateType,
        _name: &'a StateName,
    ) -> impl Future<Output = StoreOutcome> + use<'a, P> {
        // Stateless: nothing is ever buffered, so the discard is a NoOp.
        ready(StoreOutcome::NoOp)
    }
}

impl<P> sealed::Session for UnavailableState<P>
where
    P: Clone + Send + Sync + 'static,
{
    type Engine = UnavailableEngine;
}

impl<P> sealed::WritableSession for UnavailableState<P> where P: Clone + Send + Sync + 'static {}

impl<P> StateSession for UnavailableState<P>
where
    P: Clone + Send + Sync + 'static,
{
    type Loader = MemoryLoader<P>;

    fn loader(&self) -> &MemoryLoader<P> {
        &self.loader
    }
}

impl<P> WritableStateSession for UnavailableState<P> where P: Clone + Send + Sync + 'static {}

impl<P> StateLifecycle for UnavailableState<P>
where
    P: Clone + Send + Sync + 'static,
{
    type Cell = MemoryCellStore;
    type Checks = ();

    fn gate(&self) -> &SessionGate {
        &self.gate
    }

    async fn close_gate(&self) -> OpPermit<'_> {
        // Inert session: nothing contends, so no wait tags are needed.
        self.gate.close(|_waited_s| {}).await
    }

    fn seal(&self) -> impl Future<Output = StageVote> + use<'_, P> {
        ready(self.vote)
    }

    fn holds(&self) -> batch::Holds<'_> {
        self.hold.holds(self.pinned)
    }

    fn take_stage(&self, _permit: &OpPermit<'_>) -> Option<StageResult<Self::Cell, ()>> {
        // Stateless: every attempt is clean, so settle records and commits.
        Some(StageResult::Clean)
    }

    fn record_marker(
        &self,
        _marker: MessageMarker,
        _proof: MarkerWrite,
    ) -> impl Future<Output = Result<(), StateAccessError>> + use<'_, P> {
        ready(Ok(()))
    }

    fn discard_dirty(&self) {}

    fn terminate(&self) {}

    async fn reset(&self, _proof: RepinProof) {}

    fn repin(&self, _proof: RepinProof) -> Self {
        self.clone()
    }
}

impl<P> MarkerIdentity for UnavailableState<P>
where
    P: Clone + Send + Sync + 'static,
{
    fn set_reload_marker(&self, _marker: MessageMarker) {}

    fn message_marker(&self) -> Option<MessageMarker> {
        // Stateless: no event identity, so nothing filters or records.
        None
    }
}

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

/// Seals the session and returns the stage result that the seal stored. The
/// seal's vote must match the stored result.
pub(crate) async fn seal_attempt<L: StateLifecycle>(
    session: &L,
) -> Result<StageResult<L::Cell, L::Checks>> {
    let vote = session.seal().await;
    let permit = session.close_gate().await;
    let stage = session
        .take_stage(&permit)
        .ok_or_else(|| eyre!("the seal stored no stage result"))?;
    let expected = match stage {
        StageResult::Clean | StageResult::Staged(_) => StageVote::Ready,
        StageResult::Rejected(_) => StageVote::Rejected,
        StageResult::Abandoned => StageVote::Abandoned,
    };
    ensure!(
        vote == expected,
        "the seal voted {vote:?}, but its result votes {expected:?}"
    );
    Ok(stage)
}

mod admission;
pub(crate) use admission::{
    admit_collection, admit_registered, run_admit_soundness, seed_commit_evidence,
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
