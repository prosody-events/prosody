use super::SessionInner;
use super::stage::{abort_collections, abort_stages, resolve_collections};
use crate::Key;
use crate::batch::{Holds, Returned};
use crate::consumer::middleware::{MarkerWrite, RepinProof};
use crate::error::RetryAlert;
use crate::state::access::StateAccessError;
use crate::state::backend::AdmissionChecks;
use crate::state::identity::CollectionRef;
use crate::state::marker::{FrozenStage, RunList};
use crate::state::registry::CollectionDefRegistry;
use crate::state::store::CellStore;
use crate::state::{StateBackend, StateKey};
use crate::state::{StateName, StateType};
use std::future::Future;
use std::sync::Arc;
use tracing::warn;
use uuid::Uuid;

mod gate;

pub use gate::{MutatePermit, OpPermit, SessionGate};

/// The message dedup id that settlement records and the duplicate filter
/// reads. Message sessions use their event id. Deferred reloads supply
/// an override through [`MarkerIdentity::set_reload_marker`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MessageMarker(Uuid);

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

/// Shows that a promote finished, so a Committed row names the messages of
/// the attempt. Only keyed state makes this value.
pub struct Promoted(pub(in crate::state) ());

/// Shows that an attempt buffered no change that needs a promote, so no
/// Committed row names its messages. Only keyed state makes this value.
pub struct Clean(pub(in crate::state) ());

/// Shows that the keyed state of an attempt is durable. Settle makes the
/// required dedup record of a success only with it. The proof sets the
/// order of the records: after a promote they run at once, and after a
/// clean stage they run in offset order.
pub enum Persisted {
    /// A promote finished.
    Promoted(Promoted),
    /// No promote was necessary.
    Clean(Clean),
}

/// A whole checkpoint that ended. It holds the session gate until it drops,
/// so the records of the messages that it completed end before any later
/// keyed-state change. Only keyed state makes this value.
#[must_use]
pub struct Checkpoint<'a> {
    /// The session gate, which the checkpoint holds until it drops.
    pub(in crate::state) _permit: MutatePermit<'a>,
    /// The earlier messages of a run that the checkpoint completed, messages
    /// 1 to k − 1, with the proof that their state is durable. `None`
    /// outside a run and in its first call.
    pub(crate) completed: Option<(Persisted, Returned)>,
}

/// Shows that an attempt left no stage to resolve: a [`restore`] finished, or
/// the attempt never sealed. Only this module makes this value. Settle makes
/// each other record of an ended attempt only with it. A checkpoint records
/// with its [`Checkpoint`].
pub struct Restored(());

/// The result of one attempt's stage.
///
/// Every stage result is promoted or restored once, or left to admission.
/// A result that a panic or a dropped dispatch discards keeps the admission
/// proof. So does a checkpoint stage that stops when its event ends. That is
/// safe only because both exits end the partition task, and the next owner
/// starts with an empty check set.
/// The session holds at most one result at a time. Only the seal at the end
/// of an attempt fills the slot, and it checks first that the slot is empty.
/// Settle, the attempt reset, and an abandon each take the result out.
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

/// The vote of keyed state at the end of an attempt. See
/// [`StageResult::vote`].
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StageVote {
    /// The attempt staged its changes, or had none.
    Ready,
    /// The store rejected the stage.
    Rejected,
    /// Shutdown stopped the stage.
    Abandoned,
}

/// One attempt's staged collections. Only the seal constructs this value.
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
    /// The vote that this result casts at the end of an attempt.
    pub(crate) fn vote(&self) -> StageVote {
        match self {
            Self::Clean(_) | Self::Staged(_) => StageVote::Ready,
            Self::Rejected(_) => StageVote::Rejected,
            Self::Abandoned => StageVote::Abandoned,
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
        shutdown: &(impl Fn() -> bool + Sync),
    ) -> Option<StateAccessError> {
        let (store, registry, key) = (&self.store, &self.registry, &self.key);
        let restored = abort_stages(store, registry, key, &self.touched, alert, shutdown).await;
        restored.then_some(self.error)
    }
}

impl<S: CellStore, K: AdmissionChecks> Staged<S, K> {
    /// Commits every staged collection. Promote writes only framework evidence
    /// and the cells that the stage wrote, so it repeats each failure until
    /// the store accepts it. Returns `None` when shutdown stopped it, after
    /// it removes the admission proof.
    #[must_use]
    pub(crate) async fn promote(
        self,
        alert: &RetryAlert,
        shutdown: impl Fn() -> bool + Sync,
    ) -> Option<Promoted> {
        if resolve_collections(&self.store, &self.collections, alert, &shutdown).await {
            return Some(Promoted(()));
        }
        unmark(&self.checks, &self.key).await;
        None
    }
}

/// Restores the committed state of each collection that an attempt's stage
/// touched. An attempt that never sealed left no stage result, so it has
/// nothing to restore. Returns `None` when shutdown stopped the restore or the
/// stage. Admission then resolves the residue. A [`Restored`] value does not
/// prove that no residue exists: a failed stage write can land after the
/// restore. Such a write carries a stage id that no `Committed` row certifies.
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
             the next event for the key."
        );
    }
}

/// Framework-only lifecycle over a dispatch session: the attempt seal, the
/// checkpoint, the stage-result take, the marker record, and the attempt,
/// call, and teardown verbs.
pub trait StateLifecycle: Clone + Send + Sync + 'static {
    /// The uniform durable cell store the session settles against —
    /// [`KeyedStateSession`](super::KeyedStateSession) projects its
    /// backend's store (`B::Cell`).
    type Cell: CellStore;

    /// The admission proof store.
    type Checks: AdmissionChecks;

    /// Closes the session's gate with one acquire and returns the permit. The
    /// gate phase becomes `Closed`. The wait warnings name this session's
    /// event and key. See [`SessionGate::close`].
    fn close_gate(&self) -> impl Future<Output = OpPermit<'_>> + Send + use<'_, Self>;

    /// Ends a successful attempt. Closes the session gate and stages the
    /// attempt's buffered changes under a new stage id, then stores the
    /// [`StageResult`] for [`Self::take_stage`] and returns its vote.
    /// `ReadCommitted` collections stage provisional cells. `ReadUncommitted`
    /// collections write resolved values. An attempt that buffered nothing
    /// stores `Clean` with no store call, also during shutdown. Transient and
    /// terminal failures repeat until shutdown. The stage reads both layers
    /// of the dirty buffer, and a successful stage drains them. A failed stage
    /// leaves the buffer whole, so a repeat stages the same changes. The
    /// markers of the stage carry `run`, the dedup ids of the later messages of
    /// a run. A single event passes an empty list.
    fn seal(&self, run: RunList) -> impl Future<Output = StageVote> + Send + use<'_, Self>;

    /// The hold gate of the attempts' batch objects, seen from this clone's
    /// attempt epoch.
    fn holds(&self) -> Holds<'_>;

    /// Checkpoints the whole attempt under one mutate permit. It flushes the
    /// held work and the batch objects through both phases, then stages and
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
    /// empty. The permit proves that the caller holds a session gate.
    #[must_use]
    fn take_stage(&self, permit: &OpPermit<'_>) -> Option<StageResult<Self::Cell, Self::Checks>>;

    /// Records the message dedup id with an idempotent upsert.
    /// The boundary retries failures before it commits the source.
    fn record_marker(
        &self,
        marker: MessageMarker,
        proof: MarkerWrite,
    ) -> impl Future<Output = Result<(), StateAccessError>> + Send + use<'_, Self>;

    /// Discards this event's dirty cells. The permit proves that the caller
    /// holds the session gate, so no operation reads the buffer while it
    /// changes. The dirty store lives as long as the partition, so each event
    /// must clear its own cells. [`Self::reset`] calls it before the epoch
    /// bump, and the `Drop` of
    /// [`EventStateScope`](crate::state::manager::EventStateScope) calls it
    /// when the gate is free. A successful [`Self::seal`] drained the buffer
    /// already. Promote and restore never read the dirty buffer. The reload
    /// marker stays.
    fn discard_dirty(&self, permit: &OpPermit<'_>);

    /// The session gate, when no operation holds it. A sync `Drop` uses it,
    /// because it cannot wait.
    fn try_gate(&self) -> Option<OpPermit<'_>>;

    /// Marks this session terminated. It is sync and idempotent. The `Drop`
    /// of [`EventStateScope`](crate::state::manager::EventStateScope) calls it
    /// on every dispatch exit, also when a future drops mid-flight. The panic
    /// unwind calls it under the held closed gate. After it, every op on any
    /// clone fails: a read fails `Terminated`, and a mutation past the closed
    /// gate fails `SessionClosed`. It writes no epoch, so a leaked stale clone
    /// stays fenced by its old pin.
    fn terminate(&self);

    /// Completes once [`Self::terminate`] ran. A detached checkpoint stops
    /// when it completes, so no step of the checkpoint outlives its event.
    fn ended(&self) -> impl Future<Output = ()> + Send + use<'_, Self>;

    /// The attempt-boundary transition. Under **one** gate hold it reopens
    /// the gate, restores this attempt's stage result, discards the dirty
    /// overlay, and bumps the epoch. A stale queued write therefore cannot
    /// land between the clear and the bump and survive into the next attempt.
    /// The next seal mints a new stage id, so each attempt stages under its
    /// own id. This and [`next_call`](Self::next_call) are the epoch's only
    /// bump sites, and this is the gate's only reopen site. Gated by
    /// [`RepinProof`] so a lone bump (a partial reset with no matching
    /// re-pin) is unwritable outside the mint sites.
    fn reset(&self, proof: RepinProof) -> impl Future<Output = ()> + Send + use<'_, Self>;

    /// Advances a run to its next call. Under one gate hold, it folds the
    /// call layer of the dirty buffer into the base, bumps the epoch, and
    /// moves the open hold gate to the new epoch. Unlike
    /// [`reset`](Self::reset), it keeps the dirty overlay and the held work,
    /// so call k reads what calls 1 to k - 1 wrote, and a rollback in call k
    /// discards only the writes of call k. A handle of an earlier call fails
    /// `Terminated`.
    fn next_call(&self, proof: RepinProof) -> impl Future<Output = ()> + Send + use<'_, Self>;

    /// A session clone re-pinned to the current epoch. Gated by
    /// [`RepinProof`], so only its mint sites produce a live view.
    fn repin(&self, proof: RepinProof) -> Self;
}

/// The message dedup id of a session. It is not on [`StateLifecycle`], so
/// the settlement interface has no marker methods. The message-defer reload
/// sets the override and the dedup filter reads it, both through
/// [`MarkerHandle`](super::MarkerHandle). The settle boundary reads it on its
/// lifecycle session.
pub trait MarkerIdentity {
    /// Sets the reload override: the dedup id of the message that the
    /// current dispatch loaded from the defer queue. Only the message-defer
    /// reload calls it, after the load and before the inner dispatch.
    ///
    /// The last call wins, and nothing clears the override. After an unclear
    /// queue advance, a retry of the same defer timer can load the next
    /// queued message, so the override must move to that id. A clear is not
    /// necessary. Each settle path that reads [`Self::message_marker`] ran the
    /// inner handler of the final attempt. That attempt's reload set the
    /// override.
    fn set_reload_marker(&self, marker: MessageMarker);

    /// The dedup id of this event: the id of a message session, the reload
    /// override of a timer session, or `None` for a pure timer, whose
    /// trigger commit is its dedup. A message session never reads the
    /// override.
    fn message_marker(&self) -> Option<MessageMarker>;
}
