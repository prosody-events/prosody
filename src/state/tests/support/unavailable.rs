//! The stateless session stub, which contexts without keyed state mount.

use crate::batch::{self, HoldGate};
use crate::consumer::middleware::{MarkerWrite, RepinProof};
use crate::loader::MemoryLoader;
use crate::state::access::StateAccessError;
use crate::state::cell::Projection;
use crate::state::cell_key::{CellKey, CellRef, Scan, Section};
use crate::state::collection::{MutationJournal, StateSession, WritableStateSession, sealed};
use crate::state::descriptor::StructuralIdentity;
use crate::state::marker::RunList;
use crate::state::memory::MemoryCellStore;
use crate::state::registry::CollectionDef;
use crate::state::session::sealed::{Checkpoint, Clean, MarkerIdentity, StateLifecycle};
use crate::state::session::{
    AttemptEpoch, MessageMarker, MutatePermit, OpPermit, SessionGate, StageResult, StageVote,
};
use crate::state::store::{Answers, ReadBatch};
use crate::state::{StateName, StateType, StoreOutcome};
use color_eyre::eyre::Result;
use futures::stream::{self, Stream};
use parking_lot::Mutex;
use std::fmt;
use std::future::{Future, pending, ready};
use std::ops::{Deref, DerefMut};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::time::sleep;

/// Stateless session stub: every state op reports
/// [`StateAccessError::Unavailable`] and the lifecycle is inert. Mounted by
/// contexts that carry no keyed state, so a bind against them fails Permanent.
#[derive(Clone)]
pub struct UnavailableState<P> {
    loader: MemoryLoader<P>,
    /// The session gate. Clones share it.
    gate: Arc<SessionGate>,
    /// The hold gate that a test leaf with batch tables arms.
    hold: Arc<HoldGate>,
    /// The attempt epoch of this stub's view of the hold gate.
    pinned: AttemptEpoch,
    /// The live epoch, which a next call of a run moves. Clones share it.
    epoch: Arc<Mutex<AttemptEpoch>>,
    /// The vote that every seal returns.
    vote: StageVote,
    /// How long each seal takes.
    stage: Duration,
    /// Whether a seal returned. Clones share it.
    sealed: Arc<AtomicBool>,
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
            epoch: Arc::new(Mutex::new(AttemptEpoch::INITIAL)),
            vote: StageVote::Ready,
            stage: Duration::ZERO,
            sealed: Arc::new(AtomicBool::new(false)),
        }
    }

    /// A stub of the next attempt epoch on the same hold gate.
    #[must_use]
    pub fn next_attempt(&self) -> Self {
        let pinned = self.pinned.next();
        Self {
            pinned,
            epoch: Arc::new(Mutex::new(pinned)),
            ..self.clone()
        }
    }

    /// The stub whose seals vote `vote`.
    #[must_use]
    pub fn with_vote(self, vote: StageVote) -> Self {
        Self { vote, ..self }
    }

    /// The stub whose seals take `stage` before they vote.
    #[must_use]
    pub fn with_stage(self, stage: Duration) -> Self {
        Self { stage, ..self }
    }

    /// The session gate.
    #[must_use]
    pub fn gate(&self) -> &SessionGate {
        &self.gate
    }

    /// Whether a seal of this stub or a clone returned.
    #[must_use]
    pub fn sealed(&self) -> bool {
        self.sealed.load(Ordering::Acquire)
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

    async fn close_gate(&self) -> OpPermit<'_> {
        // Inert session: nothing contends, so no wait tags are needed.
        self.gate.close(|_waited_s| {}).await
    }

    async fn seal(&self, _run: RunList) -> StageVote {
        if !self.stage.is_zero() {
            sleep(self.stage).await;
        }
        self.sealed.store(true, Ordering::Release);
        self.vote
    }

    fn holds(&self) -> batch::Holds<'_> {
        self.hold.holds(self.pinned)
    }

    /// Flushes the held work as a real session does, and stages nothing.
    async fn checkpoint(&self) -> Result<Checkpoint<'_>, StateAccessError> {
        let permit = MutatePermit::witness(self.gate.read().await);
        drop(self.holds().flush(&permit).await?);
        Ok(Checkpoint {
            _permit: permit,
            completed: None,
        })
    }

    fn take_stage(&self, _permit: &OpPermit<'_>) -> Option<StageResult<Self::Cell, ()>> {
        // Stateless: every attempt is clean, so settle records and commits.
        Some(StageResult::Clean(Clean(())))
    }

    fn record_marker(
        &self,
        _marker: MessageMarker,
        _proof: MarkerWrite,
    ) -> impl Future<Output = Result<(), StateAccessError>> + use<'_, P> {
        ready(Ok(()))
    }

    fn discard_dirty(&self, _permit: &OpPermit<'_>) {}

    fn try_gate(&self) -> Option<OpPermit<'_>> {
        self.gate.try_read()
    }

    fn terminate(&self) {}

    fn ended(&self) -> impl Future<Output = ()> + Send + use<'_, P> {
        pending()
    }

    async fn reset(&self, _proof: RepinProof) {}

    async fn next_call(&self, _proof: RepinProof) {
        let permit = self.gate.read().await;
        let next = {
            let mut epoch = self.epoch.lock();
            *epoch = epoch.next();
            *epoch
        };
        self.hold.holds(next).next_call(&permit);
    }

    fn repin(&self, _proof: RepinProof) -> Self {
        Self {
            pinned: *self.epoch.lock(),
            ..self.clone()
        }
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
