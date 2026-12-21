use crate::Key;
use crate::SegmentId;
use crate::batch::{AttemptView, CallScope, CancelSignal, EarlierCalls, Sends};
use crate::consumer::middleware::{DispatchProof, MarkerWrite};
use crate::coordinator::Completes;
use crate::coordinator::{Plan, Transactional};
use crate::decision::Run;
use crate::record::timer_source;
use crate::state::TimerEventRef;
use crate::state::access::StateAccessError;
use crate::state::backend::AdmissionChecks;
use crate::state::identity::CollectionRef;
use crate::state::marker::{FrozenStage, LaterIds};
use crate::state::store::CellStore;
use crate::timers::duration::CompactDuration;
use std::future::{Future, ready};
use uuid::Uuid;

mod gate;
mod result;

pub use gate::{MutatePermit, OpPermit, SessionGate};
pub(crate) use result::restore;
pub(super) use result::unmark;
pub use result::{Rejection, StageResult, StageStatus, Staged};

/// The dedup id that settlement records and the duplicate filter reads.
/// Message sessions use their event id. A deferred reload supplies an
/// override through [`MarkerIdentity::set_reload`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MessageMarker(Uuid);

/// The event that a deferred retry loads and runs on a timer session, in
/// place of the retry timer that fired. The session keeps the last one.
///
/// **Invariant:** a reload has a dedup id, which is also its send source.
/// The dedup filter reads it, settle records it, and recovery records it
/// from a decided batch. So a reload whose decision is durable never runs
/// its handler again, also when its queue entry stays.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reload {
    /// A deferred message, by its dedup id.
    Message(MessageMarker),
    /// A deferred application timer, as it fired first.
    Timer(TimerEventRef),
}

impl Reload {
    /// The dedup id of this reload on the timer `segment` of `key`. A timer
    /// reload uses the [`timer_source`] of the stored timer.
    #[must_use]
    pub(crate) fn marker(self, segment: SegmentId, key: &str) -> MessageMarker {
        match self {
            Self::Message(marker) => marker,
            Self::Timer(timer) => MessageMarker::new(timer_source(segment, key, timer)),
        }
    }
}

impl MessageMarker {
    /// Wraps a message's dedup id.
    #[must_use]
    pub(crate) fn new(dedup_id: Uuid) -> Self {
        Self(dedup_id)
    }

    /// The raw id for dedup writes and lookups.
    #[must_use]
    pub(crate) fn into_uuid(self) -> Uuid {
        self.0
    }
}

/// One collection's staged cells and frozen marker, retained for promote or
/// restore. Only `ReadCommitted` collections enter the stage result. A
/// clear-only collection has no cell writes. The durable marker stores
/// coordinates. The stage result retains values so promote needs no cell
/// reload.
pub struct StagedCollection {
    pub(super) collection: CollectionRef,
    pub(super) stage: FrozenStage,
}

/// The run of one session in a batch decision. It wraps [`Run`] because this
/// public sealed trait cannot name a crate-private type.
pub struct DecisionRun(pub(crate) Run);

/// Shows that a promote finished, so a Committed row names the messages of
/// the attempt. It holds the later ids of its stage. Only `Staged::promote`
/// creates this value.
pub struct Promoted(LaterIds);

/// Shows that an attempt buffered no change that needs a promote, so no
/// Committed row names its messages. It holds the later ids of its stage.
/// Only keyed state creates this value.
pub struct Clean(pub(in crate::state) LaterIds);

/// Shows that the keyed state of an attempt is durable. Settle records the
/// dedup ids of a successful attempt only when it holds this value: the
/// session's id and the later ids of the stage. The value also decides the
/// order of the records.
pub enum Persisted {
    /// A promote finished.
    Promoted(Promoted),
    /// No promote was necessary.
    Clean(Clean),
}

/// A whole checkpoint that ended. It holds the session gate until it drops,
/// so the records of the messages that it completed end before any later
/// keyed-state change. Only keyed state creates this value.
#[must_use]
pub struct Checkpoint<'a, B> {
    /// The session gate, which the checkpoint holds until it drops.
    pub(in crate::state) _permit: MutatePermit<'a>,
    /// The earlier messages of a run that the checkpoint completed, messages
    /// 1 to k − 1, and a `Persisted` value. `None` outside a run and in its
    /// first call.
    pub(crate) completed: Option<(Persisted, EarlierCalls)>,
    /// The committed batch of the held sends that the checkpoint published.
    /// Settle retires it only after the records of the completed messages.
    pub(crate) batch: Option<B>,
}

/// Shows that an attempt left no stage to resolve: a [`restore`] finished, or
/// the attempt never staged. Only this module creates this value. Settle
/// records each other message of an ended attempt only with it. A checkpoint
/// records with its [`Checkpoint`].
pub struct Restored(());

impl Persisted {
    /// The dedup ids of the later messages of a run that the stage names.
    /// A single event has none.
    pub(crate) fn later(&self) -> &LaterIds {
        match self {
            Self::Promoted(Promoted(later)) | Self::Clean(Clean(later)) => later,
        }
    }
}

/// Framework-only lifecycle of a dispatch session. It stages an attempt, takes
/// a checkpoint, takes the stage result, records the message dedup id, and
/// moves between attempts, calls, and teardown.
pub trait StateLifecycle: Clone + Send + Sync + 'static {
    /// The uniform durable cell store the session settles against —
    /// [`KeyedStateSession`](super::KeyedStateSession) projects its
    /// backend's store (`B::Cell`).
    type Cell: CellStore;

    /// The admission proof store.
    type Checks: AdmissionChecks;

    /// The transactional sends of the partition.
    type Transactional: Transactional;

    /// The transactional sends of the partition.
    fn transactional(&self) -> &Self::Transactional;

    /// Sends `sends` in a new Kafka transaction when the partition sends
    /// transactionally, and keeps the open transaction for
    /// [`Self::take_prepared`]. Returns `sends` when the partition does not
    /// send transactionally. The transaction completes the calls of `plan`.
    /// See [`Transactional::prepare`].
    ///
    /// # Errors
    ///
    /// The future returns the failure of the prepare.
    fn prepare<'a>(
        &'a self,
        sends: Sends,
        plan: Plan,
        cancel: CancelSignal<'a>,
    ) -> Result<
        impl Future<Output = Result<(), <Self::Transactional as Transactional>::Error>> + Send + 'a,
        Sends,
    >;

    /// Takes the open transaction of the current attempt and leaves the slot
    /// empty. Dropping it only schedules the abort, so the caller awaits
    /// [`Transactional::abort_open`]. The permit shows that the caller holds a
    /// session gate.
    #[must_use]
    fn take_prepared(
        &self,
        permit: &OpPermit<'_>,
    ) -> Option<<Self::Transactional as Transactional>::Prepared>;

    /// Whether the open transaction of a whole commit has not yet passed its
    /// decision or failed the attempt. A call that returns then fails its
    /// attempt.
    fn publishing(&self) -> bool;

    /// Stop this assignment when a transaction or a deferred timer has
    /// an uncertain outcome. Retry and settle abandon the event. Only a
    /// new owner can resume after recovery.
    fn give_to_recovery(&self);

    /// Whether recovery owns the event. See [`Self::give_to_recovery`].
    fn recovery_owns(&self) -> bool;

    /// The size in bytes of the run of a batch decision for the calls of
    /// `plan`, without its outputs. The stage names each collection that the
    /// attempt changed so far. A prepare sizes the decision from it.
    fn planned_len(&self, plan: Plan) -> usize;

    /// The run of a batch decision for the stage result `stage`, with no
    /// outputs. Its source names the calls of `completes`. `None` when the
    /// stage cannot be decided.
    fn decision_run(
        &self,
        stage: &StageResult<Self::Cell, Self::Checks>,
        completes: Completes<'_>,
    ) -> Option<DecisionRun>;

    /// Acquires the session's gate once, closes the state, and returns the
    /// permit. The batch `Lifecycle` says what each handle may then do. The
    /// wait warnings name this session's event and key. See
    /// [`SessionGate::acquire`].
    fn close_state(&self) -> impl Future<Output = OpPermit<'_>> + Send + use<'_, Self>;

    /// Ends a successful attempt. Closes the state through
    /// [`Self::close_state`]. Stages the attempt's buffered changes under a
    /// new stage id. Stores the [`StageResult`] for [`Self::take_stage`] and
    /// returns its status.
    ///
    /// `ReadCommitted` collections stage provisional cells. `ReadUncommitted`
    /// collections write resolved values. An attempt that buffered nothing
    /// stores `Clean` with no store call, also during shutdown.
    ///
    /// Transient and terminal failures repeat until shutdown. The stage reads
    /// both layers of the dirty store, and a successful stage drains them. A
    /// failed stage leaves the buffer intact, so a repeat stages the same
    /// changes. The markers of the stage carry `run`, the dedup ids of the
    /// later messages of a run. A single event passes no later ids.
    fn stage_attempt(
        &self,
        run: LaterIds,
    ) -> impl Future<Output = StageStatus> + Send + use<'_, Self>;

    /// The attempt gate of the attempts' batch objects, seen from this clone's
    /// scope.
    fn attempt_view(&self) -> AttemptView<'_>;

    /// Checkpoints the whole attempt under one mutate permit. It flushes the
    /// held work and the batch objects through both phases. Then it stages and
    /// promotes every collection that the attempt changed, under a new stage
    /// id. It returns the messages that it completed, per
    /// [`Checkpoint::completed`].
    ///
    /// When the partition sends transactionally, the checkpoint publishes
    /// the held sends in the order of [`crate::coordinator`]. It returns the
    /// committed batch in [`Checkpoint::batch`], which settle retires.
    ///
    /// # Errors
    ///
    /// An admission refusal, a batch flush failure, the store's rejection of
    /// the stage after a restore, or `Terminated` at shutdown.
    fn checkpoint(
        &self,
    ) -> impl Future<
        Output = Result<
            Checkpoint<'_, <Self::Transactional as Transactional>::Committed>,
            StateAccessError,
        >,
    > + Send
    + use<'_, Self>;

    /// Takes the stage result of the current attempt and leaves the slot
    /// empty. The permit shows that the caller holds a session gate.
    #[must_use]
    fn take_stage(&self, permit: &OpPermit<'_>) -> Option<StageResult<Self::Cell, Self::Checks>>;

    /// Records the message dedup id with an idempotent upsert.
    /// The boundary retries failures before it commits the source.
    fn record_marker(
        &self,
        marker: MessageMarker,
        proof: MarkerWrite,
    ) -> impl Future<Output = Result<(), StateAccessError>> + Send + use<'_, Self>;

    /// Discards this event's dirty cells. The permit shows that the caller
    /// holds the session gate, so no gated operation reads the buffer while
    /// it changes. The dirty store lives as long as the partition, so each
    /// event must clear its own cells. A successful [`Self::stage_attempt`]
    /// drained the buffer already.
    ///
    /// Promote and restore never read the dirty store. The reload override
    /// stays.
    fn discard_dirty(&self, permit: &OpPermit<'_>);

    /// Ends the event. It is sync and idempotent. After it, every op on every
    /// clone fails `Terminated`. The `Drop` of
    /// [`EventStateScope`](crate::state::manager::EventStateScope) calls it on
    /// every exit of the dispatch.
    fn terminate(&self);

    /// Completes after [`Self::terminate`] has run. A detached checkpoint stops
    /// when it completes, so no step of the checkpoint outlives its event.
    fn ended(&self) -> impl Future<Output = ()> + Send + use<'_, Self>;

    /// The attempt-boundary transition. Under **one** session-gate permit it
    /// restores this attempt's stage result, discards the dirty store, and
    /// starts the next attempt on the attempt gate. A stale queued write
    /// therefore cannot arrive between the clear and that start, and so it
    /// cannot survive into the next attempt.
    ///
    /// The next attempt stage creates a new stage id, so each attempt stages
    /// under its own id. A [`DispatchProof`] value gates this method.
    fn reset(&self, proof: DispatchProof) -> impl Future<Output = ()> + Send + use<'_, Self>;

    /// Merges the call layer of a run into the base, under one session-gate
    /// permit.
    /// Unlike [`reset`](Self::reset), it keeps the dirty store and the held
    /// work. So call k reads what calls 1 to k - 1 wrote. A rollback in call
    /// k discards only the writes of call k. Its permit also makes each
    /// commit of the earlier call end before the next call starts.
    fn next_call(&self) -> impl Future<Output = ()> + Send + use<'_, Self>;

    /// Drops the call layer of a run, under one session-gate permit: the
    /// writes of the call that failed. The base keeps the writes of the
    /// earlier calls. The permit makes each state operation of the failed
    /// call end before the drop.
    fn discard_call(&self) -> impl Future<Output = ()> + Send + use<'_, Self>;

    /// A clone of this session with the middleware scope of the current
    /// attempt. A [`DispatchProof`] value gates it.
    fn in_middleware(&self, proof: DispatchProof) -> Self;

    /// A clone of this session whose handles work only during the handler
    /// call `call`. Only the leaf calls it, with the scope of the call that
    /// it started.
    fn in_call(self, call: CallScope) -> Self;
}

/// The message dedup id of a session. It is not on [`StateLifecycle`], so
/// the settlement interface has no marker methods. The message-defer reload
/// sets the override and the dedup filter reads it, both through
/// [`MarkerHandle`](super::MarkerHandle). The settle boundary reads it on its
/// lifecycle session.
pub trait MarkerIdentity {
    /// The partition key lets hooks use the same timer queue as their call.
    fn timer_key(&self) -> Option<Key> {
        None
    }

    /// Read the record of another timer without changing this event's identity.
    fn recorded_timer(
        &self,
        _timer: TimerEventRef,
    ) -> impl Future<Output = Result<bool, StateAccessError>> + Send {
        ready(Err(StateAccessError::Terminated))
    }

    /// The retention of the dedup record that certifies a timer reload.
    fn dedup_ttl(&self) -> CompactDuration {
        CompactDuration::MIN
    }

    /// Whether the store rejected the stage of this attempt.
    fn rejected(&self) -> bool {
        false
    }

    /// Sets the reload override: the event that the current dispatch loaded
    /// from a defer queue. Only the defer reloads call it, after the load and
    /// before the inner dispatch.
    ///
    /// The last call wins, and nothing clears the override. An unclear queue
    /// advance can happen. Then a retry of the same defer timer can load the
    /// next queued message, so the override must move to that id. A clear is
    /// not necessary. Each settle path that reads [`Self::message_marker`] ran
    /// the inner handler of the final attempt. That attempt's reload set the
    /// override.
    fn set_reload(&self, reload: Reload);

    /// The dedup id of this event. It is the id of a message session or the
    /// [`Reload::marker`] of a timer session. A timer without a reload has
    /// `None`, because its trigger commit is its dedup. A message session
    /// never reads the override.
    fn message_marker(&self) -> Option<MessageMarker>;

    /// The source from which the handler's sends derive their identities.
    /// It is the [`Self::message_marker`] when there is one. Otherwise it is
    /// the [`timer_source`] of the timer that fired.
    fn send_source(&self) -> Uuid;
}
