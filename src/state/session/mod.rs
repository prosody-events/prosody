//! Per-event keyed-state sessions.
//!
//! A session owns an overlay over the partition's committed cell store. Clones
//! share the dirty workspace and event identity. Collection handles use scoped
//! operations through the session gate. The gate serializes operations and
//! fences stale attempt handles.
//!
//! The seal at the end of each successful attempt closes the gate and stages
//! each `ReadCommitted` collection under a stage id of that attempt.
//! `ReadUncommitted` collections write resolved values during the seal. The
//! session holds the stage result until settle takes it. Settle promotes a
//! successful stage, then records dedup evidence and commits the source.
//! Settle restores every other stage first.
//!
//! `EventSession` bundles the writable session with sealed lifecycle and marker
//! interfaces. Downstream code cannot implement those interfaces. Retry resets
//! the session: it restores the stage, discards the overlay, and advances the
//! attempt epoch. A deferred reload retains its last message identity across
//! that reset.

use crate::batch::HoldGate;
use crate::consumer::partition::ShutdownPhase;
use crate::state::collection::WritableStateSession;
use crate::state::dirty::DirtyStore;
use crate::state::overlay::Overlay;
use crate::state::publisher::TopicRoutes;
use crate::state::registry::CollectionDefRegistry;
use crate::state::{EventRef, StateBackend, StateKey};
use crate::timers::duration::CompactDuration;
use parking_lot::{Mutex as SyncMutex, RwLock};
pub(in crate::state) use sealed::MutatePermit;
use sealed::{MarkerIdentity, StateLifecycle};
pub(crate) use sealed::{MessageMarker, OpPermit, SessionGate, StageResult, StageVote};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::{Notify, watch};

mod access;
mod checkpoint;
mod keyed;
mod lifecycle;
mod stage;
#[cfg(test)]
mod tests;

pub(crate) use access::{LifecycleAccess, MarkerAccessExt};
pub(crate) use checkpoint::run_to_end;
pub use keyed::KeyedStateSession;

/// The per-event session bound: a writable collection session that also
/// carries the settle boundary's sealed lifecycle and message-marker identity.
///
/// Method-free by design — it names no cell, permit, or command. The framework
/// threads it wherever a signature needs a whole per-event session, and
/// [`EventContext::State`](crate::consumer::event_context::EventContext::State)
/// is the one downstream crates name. Sealed by its
/// supertraits: a downstream crate can bound on it but can implement none of
/// the three, so it can never supply one.
pub trait EventSession: StateLifecycle + MarkerIdentity + WritableStateSession {}

impl<S: StateLifecycle + MarkerIdentity + WritableStateSession> EventSession for S {}

/// The framework-only halves of a per-event session: the settlement lifecycle
/// and the message-marker identity.
///
/// The module is `pub(crate)`, so downstream crates can name [`EventSession`]
/// in bounds but can neither implement its supertraits nor reach the sealed
/// surfaces: staging, promoting, and discarding are framework-only moves.
pub(crate) mod sealed;

/// Clones of the partition's termination signals, captured when a session is
/// minted so descriptor handles can guard operations without holding a context.
#[derive(Clone, Debug)]
pub struct TerminationWatch {
    shutdown: watch::Receiver<ShutdownPhase>,
    cancel: watch::Receiver<bool>,
}

impl TerminationWatch {
    /// Captures the partition shutdown phase and per-event cancellation
    /// receivers.
    #[must_use]
    pub fn new(shutdown: watch::Receiver<ShutdownPhase>, cancel: watch::Receiver<bool>) -> Self {
        Self { shutdown, cancel }
    }

    /// `true` once the partition is `Cancelling` (or later) or the event has
    /// been cancelled.
    #[must_use]
    pub fn is_terminated(&self) -> bool {
        self.is_shutdown() || *self.cancel.borrow()
    }

    /// `true` once the partition is `Cancelling` or later.
    #[must_use]
    pub(crate) fn is_shutdown(&self) -> bool {
        *self.shutdown.borrow() >= ShutdownPhase::Cancelling
    }
}

/// Construction parameters for [`KeyedStateSession`], bundled so the
/// constructor stays readable.
pub struct SessionParts<B, L>
where
    B: StateBackend,
{
    /// The partition's uniform committed cell store (the session wraps it in a
    /// per-event `Overlay`).
    pub cell: B::Cell,

    /// Per-partition shared dirty workspace; this event's `key` sub-range is
    /// cleared at each attempt/settle boundary.
    pub dirty: Arc<DirtyStore>,

    /// The dedup store for this partition.
    pub dedup: B::Dedup,

    /// Opaque per-session capability slot a [`CellResolver`] reads at resolve
    /// time.
    ///
    /// [`CellResolver`]: crate::state::descriptor::CellResolver
    pub loader: L,

    /// Registered collection definitions.
    pub(crate) registry: Arc<CollectionDefRegistry>,

    /// Segment-qualified key this session's collections live under.
    pub state_key: StateKey,

    /// The event whose stages this session owns.
    pub event: EventRef,

    /// The minimum retention for commit evidence.
    pub(crate) dedup_ttl: CompactDuration,

    /// The partition's admission checks.
    pub(crate) checks: B::Checks,

    /// The routes of the partition assignment.
    pub(crate) routes: TopicRoutes<B::Publications>,

    /// Termination signals captured at mint.
    pub termination: TerminationWatch,
}

/// The per-event attempt epoch. Bumped once per retry attempt boundary
/// ([`StateLifecycle::reset`]); a
/// handle/stream/session clone pins the epoch that was live when it was minted,
/// and every cell op fails once its pin no longer equals the session's live
/// epoch (`ensure_live`, mutator admission, `rollback`). This is what turns a
/// handle leaked past its handler attempt into an enforced `Terminated` error
/// rather than a silent write into the next attempt's transaction.
///
/// Wrapping is deliberate: 2^64 attempt boundaries is unreachable in any
/// process lifetime, and wrapping keeps the retry-forever design panic-free (a
/// checked add would be a reachable panic).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct AttemptEpoch(u64);

impl AttemptEpoch {
    /// The epoch a freshly-minted session pins (attempt 1).
    pub(in crate::state) const INITIAL: Self = Self(0);

    /// The next epoch — see the wrapping rationale on the type.
    pub(in crate::state) fn next(self) -> Self {
        Self(self.0.wrapping_add(1))
    }
}

/// Whether the event of a session ended: a flag that a task can also await.
///
/// [`StateLifecycle::terminate`] sets it. The `Drop` of
/// [`EventStateScope`](crate::state::manager::EventStateScope) calls that on
/// every exit of the dispatch, also when a future drops mid-flight. A handle
/// that outlives its event then finds `is_terminated() == true`, and a
/// detached checkpoint stops at its next await. The flag only goes from
/// `false` to `true`.
#[derive(Default)]
struct Ended {
    flag: AtomicBool,
    notify: Notify,
}

impl Ended {
    /// Sets the flag, and wakes each task that waits for it.
    fn set(&self) {
        self.flag.store(true, Ordering::Release);
        self.notify.notify_waiters();
    }

    /// Whether the flag is set.
    fn is_set(&self) -> bool {
        self.flag.load(Ordering::Acquire)
    }

    /// Completes once the flag is set. The wait registers before it reads the
    /// flag, so it cannot miss a [`Self::set`].
    async fn wait(&self) {
        let notified = self.notify.notified();
        if !self.is_set() {
            notified.await;
        }
    }
}

struct SessionInner<B, L>
where
    B: StateBackend,
{
    overlay: Overlay<B::Cell>,
    dedup: B::Dedup,
    loader: L,
    registry: Arc<CollectionDefRegistry>,
    state_key: StateKey,
    event: EventRef,
    /// The stage result of the current attempt. See [`StageResult`].
    stage: SyncMutex<Option<StageResult<B::Cell, B::Checks>>>,
    dedup_ttl: CompactDuration,
    checks: B::Checks,
    routes: TopicRoutes<B::Publications>,
    termination: TerminationWatch,
    /// The deferred-reload identity override: the dedup id of the message
    /// the current dispatch loaded, on a timer session. Last-wins and never
    /// cleared — see [`sealed::MarkerIdentity::set_reload_marker`]. Carries
    /// identity only; the commit decision lives in the settle boundary's
    /// typed classification, never in this cell's occupancy.
    reload_marker: SyncMutex<Option<MessageMarker>>,
    /// Whether the event ended. See [`Ended`].
    ended: Ended,
    /// The per-event session operation gate (KV4) — see [`SessionGate`].
    gate: SessionGate,
    /// The hold gate of the attempts' batch objects — see [`HoldGate`].
    hold: HoldGate,
    /// The shared live attempt epoch — the truth every clone of this session
    /// compares its pin against (see [`AttemptEpoch`]). Behind an `RwLock` so
    /// the store-visibility window a bare atomic exposes cannot let a racing
    /// emission read a pre-bump value; the guard is a leaf, dropped inside the
    /// one-line accessors and never held across an `.await`.
    epoch: RwLock<AttemptEpoch>,
}
