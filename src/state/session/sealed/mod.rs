use super::SessionInner;
use super::stage::{abort_collections, abort_stages, resolve_collections};
use crate::Key;
use crate::batch::{AttemptView, CallScope, CancelSignal, EarlierCalls, Sends};
use crate::consumer::middleware::{DispatchProof, MarkerWrite};
use crate::coordinator::Transactional;
#[cfg(test)]
use crate::decision::Run;
use crate::error::RetryAlert;
use crate::state::access::StateAccessError;
use crate::state::backend::AdmissionChecks;
use crate::state::identity::CollectionRef;
use crate::state::marker::{FrozenStage, LaterIds};
use crate::state::registry::CollectionDefRegistry;
use crate::state::store::CellStore;
use crate::state::{StateBackend, StateKey, TimerEventRef};
use crate::state::{StateName, StateType};
use std::future::Future;
use std::sync::Arc;
use tracing::warn;
use uuid::Uuid;

mod gate;

pub use gate::{MutatePermit, OpPermit, SessionGate};

/// The message dedup id that settlement records and the duplicate filter
/// reads. Message sessions use their event id. A deferred message reload
/// supplies an override through [`MarkerIdentity::set_reload`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MessageMarker(Uuid);

/// The event that a deferred retry loads and runs on a timer session, in
/// place of the retry timer that fired. The session keeps the last one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reload {
    /// A deferred message, by its dedup id.
    Message(MessageMarker),
    /// A deferred application timer, as it fired first. A timer has no dedup
    /// id, so it only gives the source of the sends.
    Timer(TimerEventRef),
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
#[cfg(test)]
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
pub struct Checkpoint<'a> {
    /// The session gate, which the checkpoint holds until it drops.
    pub(in crate::state) _permit: MutatePermit<'a>,
    /// The earlier messages of a run that the checkpoint completed, messages
    /// 1 to k − 1, and a `Persisted` value. `None` outside a run and in its
    /// first call.
    pub(crate) completed: Option<(Persisted, EarlierCalls)>,
}

/// Shows that an attempt left no stage to resolve: a [`restore`] finished, or
/// the attempt never staged. Only this module creates this value. Settle
/// records each other message of an ended attempt only with it. A checkpoint records
/// with its [`Checkpoint`].
pub struct Restored(());

/// The result of one attempt's stage.
///
/// Prosody promotes or restores every stage result once, or leaves it to
/// admission. A result that a panic or a dropped dispatch discards keeps the
/// admission proof. So does a checkpoint stage that stops when its event ends.
/// That is safe only because both exits end the partition task, and the next
/// owner starts with an empty check set.
///
/// The session holds at most one result at a time. Only the attempt stage at
/// the end of an attempt fills the slot, and it checks first that the slot is
/// empty. Settle, the attempt reset, and an abandon each take the result out.
#[must_use]
pub enum StageResult<S: CellStore, K: AdmissionChecks> {
    /// The attempt buffered no `ReadCommitted` change, so its state is
    /// durable with no promote.
    Clean(Clean),
    /// The stage wrote provisional cells and a Staged row for each collection.
    Staged(Staged<S, K>),
    /// The store rejected the stage. The touched collections need a restore
    /// before the source commits.
    Rejected(Rejection<S>),
    /// Shutdown stopped the stage. Admission resolves its residue.
    Abandoned,
}

/// The status of keyed state at the end of an attempt. See
/// [`StageResult::status`].
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StageStatus {
    /// The attempt staged its changes, or had none.
    Ready,
    /// The store rejected the stage.
    Rejected,
    /// Shutdown stopped the stage.
    Abandoned,
}

/// One attempt's staged collections. Only a stage creates this value.
#[must_use]
pub struct Staged<S: CellStore, K: AdmissionChecks> {
    pub(super) store: S,
    // `Vec`, not `SmallVec`: four inline entries make `Staged` 408 bytes, and
    // clippy's `large_enum_variant` then fires on `StageResult`. A boxed
    // variant would allocate once per staged event, as the `Vec` does. The
    // fold at the build site sizes the `Vec` once.
    pub(super) collections: Vec<StagedCollection>,
    pub(super) checks: K,
    pub(super) key: Key,
    /// The later ids of the stage, for the [`Promoted`] proof.
    pub(super) later: LaterIds,
}

/// The touched collections of a stage that the store rejected, with the
/// store's error. Its fields are private, so only [`Self::restore`] gives the
/// error, and only after a restore that finished.
#[must_use]
pub struct Rejection<S: CellStore> {
    store: S,
    registry: Arc<CollectionDefRegistry>,
    key: StateKey,
    touched: Arc<[(StateType, StateName)]>,
    error: StateAccessError,
}

impl<S: CellStore, K: AdmissionChecks> StageResult<S, K> {
    /// The status of this result at the end of an attempt.
    pub(crate) fn status(&self) -> StageStatus {
        match self {
            Self::Clean(_) | Self::Staged(_) => StageStatus::Ready,
            Self::Rejected(_) => StageStatus::Rejected,
            Self::Abandoned => StageStatus::Abandoned,
        }
    }

    /// Leaves the stage to admission. A staged attempt removes its admission
    /// proof, so admission resolves the residue before the next event for the
    /// key. A failed stage removed the proof already.
    pub(crate) async fn abandon(self) {
        if let Self::Staged(staged) = self {
            unmark(&staged.checks, &staged.key).await;
        }
    }
}

impl<S: CellStore> Rejection<S> {
    /// The store's rejection `error` of a stage of `session` that touched
    /// the collections `touched`.
    pub(super) fn new<B: StateBackend<Cell = S>, L>(
        session: &SessionInner<B, L>,
        touched: Arc<[(StateType, StateName)]>,
        error: StateAccessError,
    ) -> Self {
        Self {
            store: session.overlay.lower().clone(),
            registry: Arc::clone(&session.registry),
            key: session.state_key.clone(),
            touched,
            error,
        }
    }

    /// Restores the touched collections. Returns the store's rejection when
    /// the restore finished, and `None` when shutdown stopped it. Admission
    /// then resolves the residue.
    pub(crate) async fn restore(
        self,
        alert: &RetryAlert,
        shutdown: impl Fn() -> bool + Sync,
    ) -> Option<StateAccessError> {
        let Self {
            store,
            registry,
            key,
            touched,
            error,
        } = self;
        abort_stages(&store, &registry, &key, &touched, alert, &shutdown)
            .await
            .then_some(error)
    }
}

impl<S: CellStore, K: AdmissionChecks> Staged<S, K> {
    /// Commits every staged collection. Promote writes only framework evidence
    /// and the cells that the stage wrote, so it repeats each failure until
    /// the store accepts it. Returns a [`Persisted`] value. Returns `None` when
    /// shutdown stopped the promote, after it removes the admission proof.
    #[must_use]
    pub(crate) async fn promote(
        self,
        alert: &RetryAlert,
        shutdown: impl Fn() -> bool + Sync,
    ) -> Option<Persisted> {
        if resolve_collections(&self.store, &self.collections, alert, &shutdown).await {
            return Some(Persisted::Promoted(Promoted(self.later)));
        }
        unmark(&self.checks, &self.key).await;
        None
    }
}

impl Persisted {
    /// The dedup ids of the later messages of a run that the stage names.
    /// A single event has none.
    pub(crate) fn later(&self) -> &LaterIds {
        match self {
            Self::Promoted(Promoted(later)) | Self::Clean(Clean(later)) => later,
        }
    }
}

/// Restores the committed state of each collection that an attempt's stage
/// touched. An attempt that never staged left no stage result, so it has
/// nothing to restore. Returns `None` when shutdown stopped the restore or the
/// stage. Admission then resolves the residue.
///
/// A [`Restored`] value does not show that no residue exists. A failed stage
/// write can still arrive after the restore. Such a write carries a stage id
/// that no `Committed` row certifies.
#[must_use]
pub(crate) async fn restore<S: CellStore, K: AdmissionChecks>(
    stage: Option<StageResult<S, K>>,
    alert: &RetryAlert,
    shutdown: impl Fn() -> bool + Sync,
) -> Option<Restored> {
    let complete = match stage {
        None | Some(StageResult::Clean(_)) => true,
        Some(StageResult::Staged(staged)) => {
            let complete =
                abort_collections(&staged.store, &staged.collections, alert, &shutdown).await;
            unmark(&staged.checks, &staged.key).await;
            complete
        }
        Some(StageResult::Rejected(rejection)) => {
            rejection.restore(alert, &shutdown).await.is_some()
        }
        Some(StageResult::Abandoned) => false,
    };
    complete.then_some(Restored(()))
}

/// Removes the admission proof of the key. A failed removal still disables
/// the proof, so this function only logs.
pub(super) async fn unmark<K: AdmissionChecks>(checks: &K, key: &Key) {
    if let Err(error) = checks.unmark(key).await {
        warn!(
            %error,
            key = %key,
            "Prosody cannot remove the admission proof of the key. Admission still runs before \
             the next event for the key. No action is needed unless this repeats for many keys."
        );
    }
}

/// Framework-only lifecycle of a dispatch session. It stages an attempt, takes a
/// checkpoint, takes the stage result, records the message dedup id, and moves
/// between attempts, calls, and teardown.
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
    /// send transactionally. See [`Transactional::prepare`].
    ///
    /// # Errors
    ///
    /// The future returns the failure of the prepare.
    fn prepare<'a>(
        &'a self,
        sends: Sends,
        cancel: CancelSignal<'a>,
    ) -> Result<
        impl Future<Output = Result<(), <Self::Transactional as Transactional>::Error>> + Send + 'a,
        Sends,
    >;

    /// Takes the open transaction of the current attempt and leaves the slot
    /// empty. Dropping it aborts the transaction. The permit shows that the
    /// caller holds a session gate.
    #[must_use]
    fn take_prepared(
        &self,
        permit: &OpPermit<'_>,
    ) -> Option<<Self::Transactional as Transactional>::Prepared>;

    /// The run of a batch decision for the stage result `stage` of this
    /// attempt, with no outputs. `None` when the stage cannot be decided.
    #[cfg(test)]
    fn decision_run(&self, stage: &StageResult<Self::Cell, Self::Checks>) -> Option<DecisionRun>;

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
    /// # Errors
    ///
    /// An admission refusal, a batch flush failure, the store's rejection of
    /// the stage after a restore, or `Terminated` at shutdown.
    fn checkpoint(
        &self,
    ) -> impl Future<Output = Result<Checkpoint<'_>, StateAccessError>> + Send + use<'_, Self>;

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
    /// Sets the reload override: the event that the current dispatch loaded
    /// from a defer queue. Only the defer reloads call it, after the load and
    /// before the inner dispatch.
    ///
    /// The last call wins, and nothing clears the override. An unclear queue
    /// advance can happen. Then a retry of the same defer timer can load the
    /// next queued message, so the override must move to that id. A clear is not
    /// necessary. Each settle path that reads [`Self::message_marker`] ran the
    /// inner handler of the final attempt. That attempt's reload set the
    /// override.
    fn set_reload(&self, reload: Reload);

    /// The dedup id of this event. It is the id of a message session or the
    /// message reload override of a timer session. A timer without a message
    /// reload has `None`, because its trigger commit is its dedup. A message
    /// session never reads the override.
    fn message_marker(&self) -> Option<MessageMarker>;

    /// The source from which the handler's sends derive their identities.
    /// It is the [`Self::message_marker`] when there is one. Otherwise it is
    /// the [`timer_source`](crate::record::timer_source) of the timer that a
    /// [`Reload::Timer`] loaded, else of the timer that fired.
    fn send_source(&self) -> Uuid;
}
