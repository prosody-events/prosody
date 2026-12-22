//! Per-event keyed-state sessions.
//!
//! A session owns an overlay over the partition's committed cell store. Clones
//! share the dirty workspace and event identity. Collection handles use scoped
//! operations through the session gate. The gate serializes operations. The
//! attempt gate refuses a handle whose scope ended.
//!
//! The attempt stage ends each successful attempt. It takes the gate, closes
//! the state, and stages each `ReadCommitted` collection under a stage id of
//! that attempt. `ReadUncommitted` collections write resolved values during
//! the attempt stage. The session holds the stage result until settle takes
//! it. Settle promotes a successful stage, then records dedup evidence and
//! commits the source.
//! Settle restores every other stage first.
//!
//! `EventSession` bundles the writable session with sealed lifecycle and marker
//! interfaces. Downstream code cannot implement those interfaces. Retry resets
//! the session: it restores the stage, discards the overlay, and opens the
//! state for the next attempt. A deferred reload retains its last message
//! identity across that reset.

use crate::batch::AttemptGate;
use crate::consumer::middleware::defer::timer::FinalTimer;
use crate::consumer::partition::ShutdownPhase;
use crate::coordinator::Transactional;
use crate::state::collection::WritableStateSession;
use crate::state::dirty::DirtyStore;
use crate::state::overlay::Overlay;
use crate::state::publisher::TopicRoutes;
use crate::state::registry::CollectionDefRegistry;
use crate::state::{EventRef, StateBackend, StateKey};
use crate::timers::duration::CompactDuration;
use checkpoint::Publish;
use parking_lot::Mutex as SyncMutex;
pub(in crate::state) use sealed::MutatePermit;
use sealed::{MarkerIdentity, StateLifecycle};
pub(crate) use sealed::{MessageMarker, OpPermit, Reload, SessionGate, StageResult, StageStatus};
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use tokio::sync::watch;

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

    /// The transactional sends of the partition.
    pub(crate) transactional: B::Transactional,

    /// Termination signals captured at mint.
    pub termination: TerminationWatch,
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
    /// The stage result of the current attempt. See [`StageResult`]. It stays
    /// apart from the attempt gate's lifecycle, because the result is generic
    /// and the gate is not.
    stage: SyncMutex<Option<StageResult<B::Cell, B::Checks>>>,
    /// The transactional sends of the partition.
    transactional: B::Transactional,
    /// The open transaction of the current attempt's held sends, beside its
    /// stage result. See [`Publish`].
    prepared: SyncMutex<Publish<<B::Transactional as Transactional>::Prepared>>,
    /// Whether recovery owns the event. See
    /// [`StateLifecycle::give_to_recovery`].
    recovery: AtomicBool,
    dedup_ttl: CompactDuration,
    checks: B::Checks,
    routes: TopicRoutes<B::Publications>,
    termination: TerminationWatch,
    /// The deferred-reload identity override: the event the current
    /// dispatch loaded, on a timer session. Last-wins and never cleared —
    /// see [`sealed::MarkerIdentity::set_reload`]. Carries identity only;
    /// the commit decision lives in the settle boundary's typed
    /// classification, never in this cell's occupancy.
    reload: SyncMutex<Option<Reload>>,
    // A checkpoint never consumes the final timer request.
    remaining: SyncMutex<CompactDuration>,
    completion: SyncMutex<Option<FinalTimer>>,
    /// The per-event session operation gate (KV4) — see [`SessionGate`].
    gate: SessionGate,
    /// The attempt gate of the session: its batch objects and the lifecycle
    /// of its state. See [`AttemptGate`].
    attempt_gate: AttemptGate,
}
