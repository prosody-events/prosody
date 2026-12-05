use super::stage::{abort_collections, abort_stages, resolve_collections};
use crate::Key;
use crate::batch::Holds;
use crate::consumer::middleware::{MarkerWrite, RepinProof};
use crate::error::RetryAlert;
use crate::state::StateKey;
use crate::state::access::StateAccessError;
use crate::state::backend::AdmissionChecks;
use crate::state::identity::CollectionRef;
use crate::state::marker::{FrozenStage, RunList};
use crate::state::registry::CollectionDefRegistry;
use crate::state::store::CellStore;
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
// `Vec`, not `SmallVec`: four inline entries make `Staged` 408 bytes, and
// clippy's `large_enum_variant` then fires on `StageResult`. A boxed variant
// would allocate once per staged event, as the `Vec` does. The fold at the
// build site sizes the `Vec` once.
pub struct StagedCollection {
    pub(super) collection: CollectionRef,
    pub(super) stage: FrozenStage,
}

/// The result of one attempt's stage.
///
/// Every stage result is promoted or restored once, or left to admission.
/// A result that a panic or a dropped dispatch discards keeps the admission
/// proof. That is safe only because both exits end the partition task, and
/// the next owner starts with an empty check set.
/// The session holds at most one result at a time. Only the seal at the end
/// of an attempt fills the slot, and it checks first that the slot is empty.
/// Settle, the attempt reset, and an abandon each take the result out.
#[must_use]
pub enum StageResult<S: CellStore, K: AdmissionChecks> {
    /// The attempt buffered no `ReadCommitted` change.
    Clean,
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
    pub(super) collections: Vec<StagedCollection>,
    pub(super) checks: K,
    pub(super) key: Key,
}

/// The touched collections of a stage that the store rejected. Only the seal
/// constructs this value.
#[must_use]
pub struct Rejection<S: CellStore> {
    pub(super) store: S,
    pub(super) registry: Arc<CollectionDefRegistry>,
    pub(super) key: StateKey,
    pub(super) touched: Arc<[(StateType, StateName)]>,
}

impl<S: CellStore, K: AdmissionChecks> StageResult<S, K> {
    /// The vote that this result casts at the end of an attempt.
    pub(crate) fn vote(&self) -> StageVote {
        match self {
            Self::Clean | Self::Staged(_) => StageVote::Ready,
            Self::Rejected(_) => StageVote::Rejected,
            Self::Abandoned => StageVote::Abandoned,
        }
    }

    /// Restores the committed state of each collection that the stage
    /// touched. Returns `false` when shutdown stopped the restore. Admission
    /// then resolves the residue. A `true` result does not prove that no
    /// residue exists: a failed stage write can land after the restore. Such
    /// a write carries a stage id that no `Committed` row certifies.
    #[must_use]
    pub(crate) async fn restore(
        self,
        alert: &RetryAlert,
        shutdown: impl Fn() -> bool + Sync,
    ) -> bool {
        match self {
            Self::Clean => true,
            Self::Staged(staged) => {
                let complete =
                    abort_collections(&staged.store, &staged.collections, alert, &shutdown).await;
                unmark(&staged.checks, &staged.key).await;
                complete
            }
            Self::Rejected(rejection) => {
                abort_stages(
                    &rejection.store,
                    &rejection.registry,
                    &rejection.key,
                    &rejection.touched,
                    alert,
                    &shutdown,
                )
                .await
            }
            Self::Abandoned => false,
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

impl<S: CellStore, K: AdmissionChecks> Staged<S, K> {
    /// Commits every staged collection. Promote writes only framework evidence
    /// and the cells that the stage wrote, so it repeats each failure until
    /// the store accepts it. Returns `false` when shutdown stopped it, after
    /// it removes the admission proof.
    #[must_use]
    pub(crate) async fn promote(
        self,
        alert: &RetryAlert,
        shutdown: impl Fn() -> bool + Sync,
    ) -> bool {
        if resolve_collections(&self.store, &self.collections, alert, &shutdown).await {
            return true;
        }
        unmark(&self.checks, &self.key).await;
        false
    }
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

/// Framework-only lifecycle over a per-event session: the attempt seal, the
/// stage-result take, the marker record, and the attempt and teardown verbs.
pub trait StateLifecycle: Clone + Send + Sync + 'static {
    /// The uniform durable cell store the session settles against —
    /// [`KeyedStateSession`](super::KeyedStateSession) projects its
    /// backend's store (`B::Cell`).
    type Cell: CellStore;

    /// The admission proof store.
    type Checks: AdmissionChecks;

    /// The session's operation gate (KV4) — the engine acquires each
    /// operation's permit through this accessor. On the sealed lifecycle
    /// trait, not on [`EventSession`](super::EventSession): the gate is
    /// framework plumbing, never a handler surface.
    fn gate(&self) -> &SessionGate;

    /// Closes the session's gate with one acquire and returns the permit. The
    /// gate phase becomes `Closed`. The wait warnings name this session's
    /// event and key. See [`SessionGate::close`].
    fn close_gate(&self) -> impl Future<Output = OpPermit<'_>> + Send + use<'_, Self>;

    /// Ends a successful attempt. Closes the session gate and stages the attempt's
    /// buffered changes under a new stage id, then stores the
    /// [`StageResult`] for [`Self::take_stage`] and returns its vote. `ReadCommitted` collections
    /// stage provisional cells. `ReadUncommitted` collections write resolved
    /// values. An attempt that buffered nothing stores `Clean` with no store
    /// call, also during shutdown. Transient and terminal failures repeat
    /// until shutdown. A successful stage drains the dirty buffer. A failed
    /// stage leaves the buffer whole, so a repeat stages the same changes.
    /// The markers of the stage carry `run`, the dedup ids of the later
    /// messages of a run. A single event passes an empty list.
    fn seal(&self, run: RunList) -> impl Future<Output = StageVote> + Send + use<'_, Self>;

    /// The hold gate of the attempts' batch objects, seen from this clone's
    /// attempt epoch.
    fn holds(&self) -> Holds<'_>;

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

    /// Discards just this event's buffered dirty cells — the isolation step
    /// of the attempt-boundary [`Self::reset`] transition (which then bumps
    /// the epoch under the same gate hold), and the failure-path backstop
    /// that [`EventStateScope`](crate::state::manager::EventStateScope)'s
    /// `Drop` runs on every exit path (error, abandon, panic unwind).
    ///
    /// The dirty workspace is partition-lifetime (manager-owned, shared by
    /// every session clone), so it must be cleared explicitly per event.
    /// The reload identity override is deliberately **not** cleared here
    /// (never cleared at all — see [`MarkerIdentity::set_reload_marker`]).
    /// On the success path [`Self::seal`] has already drained the buffer,
    /// so the scope-drop clear is a no-op there. Promote and restore read
    /// only data that the stage result owns, never the dirty buffer.
    fn discard_dirty(&self);

    /// Flips this session terminated, synchronously and idempotently — the
    /// teardown half of the session's `is_terminated`.
    /// The [`EventStateScope`](crate::state::manager::EventStateScope)'s
    /// `Drop` calls it on every dispatch exit (including a future dropped
    /// mid-flight, where no gated teardown runs), and the panic-unwind
    /// catch calls it under the held closed gate. After it, every op on any
    /// clone of this session errors — reads/inits `Terminated`, and a
    /// current-pin mutation past the closed gate `SessionClosed` (the gate
    /// closes first in the catch). Writes no epoch: a genuinely-leaked
    /// stale clone stays fenced by its old pin regardless.
    fn terminate(&self);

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

    /// Advances a run to its next call. Under one gate hold, it bumps the
    /// epoch and moves the open hold gate to the new epoch. Unlike
    /// [`reset`](Self::reset), it keeps the dirty overlay and the held work,
    /// so call k reads what calls 1 to k - 1 wrote. A handle of an earlier
    /// call fails `Terminated`.
    fn next_call(&self, proof: RepinProof) -> impl Future<Output = ()> + Send + use<'_, Self>;

    /// A session clone re-pinned to the CURRENT epoch — the crate-internal
    /// re-pin constructor. [`RepinProof`]-gated so only the mint sites (the
    /// `next_attempt` verb, the `next_call` verb, and the settle final-hook
    /// stamp) can produce a live next-attempt, next-call, or stamped-final
    /// view.
    fn repin(&self, proof: RepinProof) -> Self;
}

/// The message commit-marker identity surface — the sole home of
/// `set_reload_marker`/`message_marker` (they are deliberately **not** on
/// [`StateLifecycle`], so the settlement surface carries no marker
/// vocabulary). Exactly three audiences reach it, each through the narrow
/// [`MarkerHandle`](super::MarkerHandle) rather than a raw session: the
/// message-defer reload path *sets* the override, and the dedup filter and
/// the settle boundary *read* it.
pub trait MarkerIdentity {
    /// Sets the deferred-reload identity override: the dedup id of the
    /// message the current dispatch loaded from the defer queue, set at
    /// exactly one site — the message-defer reload path, immediately
    /// after the load succeeds and before the inner dispatch.
    ///
    /// **Last-wins and never cleared.** Last-wins is load-bearing: a
    /// retry re-dispatch of the same defer timer after an ambiguous
    /// durable queue advance loads the *next* queued message — a
    /// different id — and the override must re-point at it (a set-once
    /// cell would dispatch message B under message A's identity). Never
    /// cleared is safe because every settle arm that consults
    /// [`Self::message_marker`] implies the final attempt's inner ran,
    /// which implies that attempt's reload performed the set — a stale
    /// read is unreachable, not merely forbidden.
    fn set_reload_marker(&self, marker: MessageMarker);

    /// The message commit-marker identity for this event: a message
    /// session's [`EventRef::Message`](crate::state::EventRef) dedup id;
    /// on a timer session, the reload override; else `None` (a pure
    /// timer, whose trigger commit is its dedup). A message session
    /// never reads the override — the match arm structurally ignores it,
    /// so a divergent override is unreadable rather than forbidden.
    fn message_marker(&self) -> Option<MessageMarker>;
}
