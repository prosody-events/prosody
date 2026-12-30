//! The stateless session stub, which contexts without keyed state mount.

use crate::batch::{self, AttemptGate, CallScope, CancelSignal, CommitKind, HandleScope, Sends};
use crate::coordinator::{Completes, Plan, Transactional};

use crate::Key;
use crate::consumer::middleware::{DispatchProof, MarkerWrite};
use crate::loader::MemoryLoader;
use crate::state::access::StateAccessError;
use crate::state::cell::Projection;
use crate::state::cell_key::{CellKey, CellRef, Scan, Section};
use crate::state::collection::{MutationJournal, StateSession, WritableStateSession, sealed};
use crate::state::descriptor::StructuralIdentity;
use crate::state::marker::LaterIds;
use crate::state::memory::MemoryCellStore;
use crate::state::registry::CollectionDef;
use crate::state::session::sealed::{
    Checkpoint, Clean, DecisionRun, MarkerIdentity, StateLifecycle,
};
use crate::state::session::{
    MessageMarker, MutatePermit, OpPermit, Reload, SessionGate, StageResult, StageStatus,
};
use crate::state::store::{Answers, ReadBatch};
use crate::state::{StateName, StateType, StoreOutcome};
use crate::timers::datetime::CompactDateTime;
use color_eyre::eyre::Result;
use futures::stream::{self, Stream};
use std::convert::Infallible;
use std::fmt;
use std::future::{Future, ready};
use std::ops::{Deref, DerefMut};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::time::sleep;
use uuid::Uuid;

/// A stateless session stub. Every state op returns
/// [`StateAccessError::Unavailable`], and the lifecycle does nothing. Contexts
/// without keyed state use it, so a bind against them fails Permanent.
#[derive(Clone)]
pub struct UnavailableState<P> {
    loader: MemoryLoader<P>,
    /// The session gate. Clones share it.
    gate: Arc<SessionGate>,
    /// The attempt gate that a test leaf with batch tables arms.
    attempt_gate: Arc<AttemptGate>,
    /// The scope of this stub's view of the attempt gate.
    scope: HandleScope,
    /// The status that every attempt stage returns.
    status: StageStatus,
    /// How long each attempt stage takes.
    stage: Duration,
    /// Whether an attempt stage returned. Clones share it.
    staged: Arc<AtomicBool>,
    /// The dedup id of the event, if it has one.
    marker: Option<MessageMarker>,
    /// The key of the event, and the application timer that it delivers.
    delivered: (Key, Option<CompactDateTime>),
}

impl<P> UnavailableState<P>
where
    P: Clone + Send + Sync + 'static,
{
    /// Creates the stateless stub.
    #[must_use]
    pub fn new() -> Self {
        let (attempt_gate, scope) = AttemptGate::with_scope();
        Self {
            loader: MemoryLoader::new(),
            gate: Arc::new(SessionGate::new()),
            scope,
            attempt_gate: Arc::new(attempt_gate),
            status: StageStatus::Ready,
            stage: Duration::ZERO,
            staged: Arc::new(AtomicBool::new(false)),
            marker: None,
            delivered: (Key::from(""), None),
        }
    }

    /// The stub of an event of `key` that delivers the application timer at
    /// `time`, if any.
    #[must_use]
    pub fn delivering(self, key: Key, time: Option<CompactDateTime>) -> Self {
        Self {
            delivered: (key, time),
            ..self
        }
    }

    /// Opens the next attempt on the same attempt gate, and returns its stub.
    pub async fn next_attempt(&self) -> Self {
        self.reset(DispatchProof::for_test()).await;
        self.in_middleware(DispatchProof::for_test())
    }

    /// The stub whose attempt stages return `status`.
    #[must_use]
    pub fn with_status(self, status: StageStatus) -> Self {
        Self { status, ..self }
    }

    /// The stub of the event whose dedup id is `marker`.
    #[must_use]
    pub fn with_marker(self, marker: MessageMarker) -> Self {
        Self {
            marker: Some(marker),
            ..self
        }
    }

    /// The stub whose attempt stages take `stage` before they return.
    #[must_use]
    pub fn with_stage(self, stage: Duration) -> Self {
        Self { stage, ..self }
    }

    /// The session gate.
    #[must_use]
    pub fn gate(&self) -> &SessionGate {
        &self.gate
    }

    /// Whether an attempt stage of this stub or a clone returned.
    #[must_use]
    pub fn staged(&self) -> bool {
        self.staged.load(Ordering::Acquire)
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

/// The stateless stub's engine. No command can run, because
/// `verify_registration` refuses before any operation opens over the stub.
///
/// `pub` for the same reason `OwnerEngine` is: it is the value of the sealed
/// `Session::Engine` associated type. The visibility of the test module keeps
/// the type private.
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
    type Transactional = ();

    fn transactional(&self) -> &() {
        &()
    }

    fn prepare<'a>(
        &'a self,
        sends: Sends,
        plan: Plan,
        cancel: CancelSignal<'a>,
    ) -> Result<impl Future<Output = Result<(), Infallible>> + Send + 'a, Sends> {
        let prepare = ().prepare(sends, self, plan, cancel)?;
        Ok(async move { prepare.await.map(drop) })
    }

    fn take_prepared(&self, _permit: &OpPermit<'_>) -> Option<Infallible> {
        None
    }

    fn publishing(&self) -> bool {
        false
    }

    async fn wait_for_checkpoint(&self) {
        drop(self.gate.lock().await);
    }

    fn give_to_recovery(&self) {}

    fn recovery_owns(&self) -> bool {
        false
    }

    fn planned_len(&self, _plan: Plan) -> usize {
        0
    }

    fn decision_run(
        &self,
        _stage: &StageResult<MemoryCellStore, ()>,
        _completes: Completes<'_>,
    ) -> Option<DecisionRun> {
        None
    }

    async fn close_state(&self) -> OpPermit<'_> {
        // Inert session: nothing contends, so no wait tags are needed.
        let permit = self.gate.acquire(|_waited_s| {}).await;
        self.attempt_gate.close_state(&permit);
        permit
    }

    async fn stage_attempt(&self, _run: LaterIds) -> StageStatus {
        if !self.stage.is_zero() {
            sleep(self.stage).await;
        }
        self.staged.store(true, Ordering::Release);
        self.status
    }

    fn attempt_view(&self) -> batch::AttemptView<'_> {
        self.attempt_gate.attempt_view(self.scope)
    }

    /// Flushes the held work as a real session does, and stages nothing.
    async fn checkpoint(&self) -> Result<Checkpoint<'_, Infallible>, StateAccessError> {
        let access = self.attempt_view().lock_accesses().await;
        let permit = MutatePermit::witness(self.gate.lock().await);
        drop(
            self.attempt_view()
                .flush(access, &permit, CommitKind::Whole)
                .await?,
        );
        Ok(Checkpoint {
            _permit: permit,
            completed: None,
            batch: None,
        })
    }

    fn take_stage(&self, _permit: &OpPermit<'_>) -> Option<StageResult<Self::Cell, ()>> {
        // Stateless: every attempt is clean, so settle records and commits.
        Some(StageResult::Clean(Clean(LaterIds::default())))
    }

    fn record_marker(
        &self,
        _marker: MessageMarker,
        _proof: MarkerWrite,
    ) -> impl Future<Output = Result<(), StateAccessError>> + use<'_, P> {
        ready(Ok(()))
    }

    fn discard_dirty(&self, _permit: &OpPermit<'_>) {}

    fn terminate(&self) {
        self.attempt_gate.end();
    }

    async fn ended(&self) {
        self.attempt_gate.ended().await;
    }

    async fn reset(&self, _proof: DispatchProof) {
        let permit = self.gate.lock().await;
        self.attempt_gate.reset(&permit);
    }

    async fn next_call(&self) {}

    async fn discard_call(&self) {}

    fn in_middleware(&self, proof: DispatchProof) -> Self {
        Self {
            scope: self.attempt_gate.middleware_scope(proof),
            ..self.clone()
        }
    }

    fn in_call(self, call: CallScope) -> Self {
        Self {
            scope: HandleScope::Call(call),
            ..self
        }
    }
}

impl<P> MarkerIdentity for UnavailableState<P>
where
    P: Clone + Send + Sync + 'static,
{
    fn set_reload(&self, _reload: Reload) {}

    /// `None` unless [`Self::with_marker`] set it.
    fn message_marker(&self) -> Option<MessageMarker> {
        self.marker
    }

    /// The marker's id, else the nil id.
    fn send_source(&self) -> Uuid {
        self.marker.map_or(Uuid::nil(), MessageMarker::into_uuid)
    }

    fn delivered_timer(&self) -> (Key, Option<CompactDateTime>) {
        self.delivered.clone()
    }
}
