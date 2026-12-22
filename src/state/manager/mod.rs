//! The partition's keyed-state manager.
//!
//! Acquisition validates descriptor identities before it returns a manager.
//! Admission resolves durable residue and retires committed sources before the
//! key can dispatch. Each dispatched event receives a session. The session
//! shares the cell store, dedup store, registry, loader, dirty workspace, and
//! the routes of the assignment.
//!
//! Kafka partition ownership provides exclusive access. The partition loop
//! derives each `EventRef` and supplies it to the manager.

mod admission;
mod provider;

use admission::{AdmissionScope, admission_step};
pub use provider::{StateAcquireError, StateManagerProvider};
#[cfg(test)]
mod tests;

use crate::consumer::middleware::deduplication::DeduplicationStore;
use crate::consumer::partition::ShutdownPhase;
use crate::error::{ClassifyError, ErrorCategory};
use crate::producer::transaction::{Decision, Pool, Publisher, failed, inspect};
use crate::state::StateAccessError;
use crate::state::backend::AdmissionChecks;
use crate::state::descriptor_identity::DescriptorIdentityStore;
use crate::state::dirty::DirtyStore;
use crate::state::publisher::TopicRoutes;
use crate::state::registry::CollectionDefRegistry;
use crate::state::resolve::finish_stage;
use crate::state::session::sealed::StateLifecycle;
use crate::state::session::{EventSession, KeyedStateSession, SessionParts, TerminationWatch};
#[cfg(test)]
use crate::state::store::CellStore;
use crate::state::{EventRef, StateBackend, StateKey};
#[cfg(test)]
use crate::state::{
    PartitionBackend,
    memory::{MemoryDescriptorIdentityStore, MemoryPublicationStore},
};
use crate::timers::TimerManager;
use crate::timers::duration::CompactDuration;
use crate::timers::store::{SegmentVersion, TriggerStore};
use crate::{Key, Partition, SegmentId, Topic};
use futures::FutureExt;
use std::error::Error;
use std::future::Future;
use std::panic::{AssertUnwindSafe, resume_unwind};
use std::slice::from_ref;
use std::sync::{Arc, OnceLock};
use tokio::sync::watch;
use tokio::task::JoinHandle;

/// The identity store error of a backend.
type IdentityErr<B> = <<B as StateBackend>::Identity as DescriptorIdentityStore>::Error;

/// The owned, per-event lifetime of a keyed-state session.
///
/// `PartitionStateManager::session` creates exactly one of these per event. It
/// is the single owner of the event's state lifetime: non-`Clone` and
/// `#[must_use]`, so a caller cannot drop it without using it. Only `run`
/// gives the session to a dispatch. It ends the event on a return or an
/// unwind. It discards the event's buffered dirty cells and terminates the
/// session.
///
/// The `Drop` terminates on every exit, also a dropped dispatch. So a handle
/// that a task keeps after this scope ends finds `is_terminated() == true`,
/// and its ops fail.
///
/// The session stays a cloned `Arc` handle ([`EventSession`]), because the
/// [`EventContext`](crate::consumer::event_context::EventContext), the
/// descriptor handles, and the FFI layer need `Clone + 'static`. The per-op
/// termination checks on that handle stop writes after the event ends.
///
/// # Dropped dispatch
///
/// A dropped dispatch runs only the `Drop`, which terminates the session.
/// The partition then ends, and its dirty store ends with it.
#[must_use]
pub struct EventStateScope<S>(S)
where
    S: EventSession;

impl<S> EventStateScope<S>
where
    S: EventSession,
{
    /// Wraps the minted session as the event's owned scope.
    pub fn new(session: S) -> Self {
        Self(session)
    }

    /// A cheap (`Arc`) clone of the session handle, for tests that drive a
    /// session with no dispatch.
    #[cfg(test)]
    pub(crate) fn handle(&self) -> S {
        self.0.clone()
    }

    /// Runs the dispatch of one event on the session, and then ends the
    /// event. It is the one catch site above every
    /// [`EventHandler`](crate::consumer::EventHandler) impl, retry included.
    ///
    /// On a return or an unwind, it ends the scope, per [`Self::end`]. On an
    /// unwind it then resumes, so a panic still stops the partition task.
    pub(crate) async fn run<F, Fut>(self, dispatch: F) -> Fut::Output
    where
        F: FnOnce(S) -> Fut,
        Fut: Future,
    {
        let output = AssertUnwindSafe(dispatch(self.0.clone()))
            .catch_unwind()
            .await;
        self.end().await;
        output.unwrap_or_else(|panic| resume_unwind(panic))
    }

    /// Ends the event. Under the session-gate permit of the close, it
    /// discards the dirty cells of the event and terminates the session. The
    /// session gate waits for each admitted operation, so a detached operation
    /// ends before the discard.
    pub(crate) async fn end(&self) {
        let permit = self.0.close_state().await;
        self.0.discard_dirty(&permit);
        self.0.terminate();
    }
}

impl<S> Drop for EventStateScope<S>
where
    S: EventSession,
{
    fn drop(&mut self) {
        self.0.terminate();
    }
}

/// A [`PartitionStateProvider`] creates this keyed-state manager for one
/// partition. It admits each key before dispatch and creates one session per
/// event. The partition loop supplies each [`EventRef`], including the message
/// dedup id; the manager does not depend on Kafka.
///
/// The trait retains type-parameter compression and symmetry with
/// [`TriggerStoreProvider`](crate::timers::store::TriggerStoreProvider).
/// Its associated `Session` lets callers name the manager without its backend
/// and loader, even with one production implementation, [`StateManager`].
pub trait PartitionStateManager: Clone + Send + Sync + 'static {
    /// Session type created for each event.
    type Session: EventSession;

    /// Creates the per-event session scope for `event` on `key`.
    ///
    /// Returns an [`EventStateScope`]: the single owned, non-`Clone` value
    /// whose lifetime models the event's. Run the dispatch through its
    /// `run`, which gives the session to the dispatch and ends the event.
    fn session(
        &self,
        key: Key,
        event: EventRef,
        termination: TerminationWatch,
    ) -> EventStateScope<Self::Session>;

    /// Finish a pending transaction before dispatch starts on this partition.
    fn recover<T: TriggerStore>(
        &self,
        timers: &TimerManager<T>,
        shutdown: &watch::Receiver<ShutdownPhase>,
    ) -> impl Future<Output = Result<Option<JoinHandle<()>>, StateAccessError>> + Send;

    /// Repairs the key's durable state before its first dispatch.
    ///
    /// An interrupted event can leave a Staged row and provisional cells in a
    /// collection. This happens when a stage of the event touched the
    /// collection and no promote or restore resolved it. Admission reads the
    /// marker rows of every discovered collection and decides each Staged row. A Committed
    /// row with the same stage id certifies a version 2 row. The old commit
    /// point certifies a version 1 row.
    ///
    /// - A certified row promotes, registered or not.
    /// - An uncertified row in a registered collection aborts with the registry
    ///   TTL.
    /// - An uncertified version 2 row in an unregistered collection stays
    ///   untouched.
    /// - Admission deletes an uncertified version 1 row in an unregistered
    ///   collection.
    ///
    /// Admission then retires each committed source: the message dedup id or
    /// the timer trigger. A permanent store rejection skips its step and does
    /// not block dispatch. Shutdown returns [`Admission::Abandoned`].
    fn admit<'a, T>(
        &'a self,
        key: Key,
        timers: &'a TimerManager<T>,
        shutdown: &'a watch::Receiver<ShutdownPhase>,
    ) -> impl Future<Output = Admission> + Send + use<'a, Self, T>
    where
        T: TriggerStore;
}

/// Admission decides whether an event can dispatch.
/// Permanent store rejections receive local repair and do not prevent dispatch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Admission {
    /// The key can dispatch an event.
    Fresh,
    /// Shutdown stopped admission.
    Abandoned,
}

/// Process-wide factory for per-partition [`PartitionStateManager`]s,
/// the keyed-state analog of
/// [`TriggerStoreProvider`](crate::timers::store::TriggerStoreProvider).
///
/// `T` is the partition's trigger-store handle, threaded through to
/// `StateBackendFactory::for_partition` (which owns the handle-passing
/// rationale).
///
/// Like [`PartitionStateManager`], kept as a trait for type-parameter
/// compression and symmetry with `TriggerStoreProvider`, not collapsed onto its
/// single production impl [`StateManagerProvider`].
pub trait PartitionStateProvider<T>: Clone + Send + Sync + 'static {
    /// Manager minted per partition assignment.
    type Manager: PartitionStateManager;

    /// Error raised when a partition's manager cannot be acquired.
    type AcquireError: ClassifyError + Error + Send + Sync + 'static;

    /// Acquires the manager for `(topic, partition)` and validates descriptor
    /// identities against the group-wide identity table.
    /// Passes the partition's `triggers` handle to the backend factory.
    ///
    /// # Errors
    ///
    /// Returns [`Self::AcquireError`] if backend creation or identity
    /// validation fails. The partition loop retries until shutdown.
    fn acquire(
        &self,
        topic: Topic,
        partition: Partition,
        triggers: T,
    ) -> impl Future<Output = Result<Self::Manager, Self::AcquireError>> + Send + use<'_, Self, T>;
}

struct StateManagerInner<B, L>
where
    B: StateBackend,
{
    pool: Arc<Pool>,
    publisher: OnceLock<Publisher>,
    selected: bool,
    cell: B::Cell,
    /// Per-partition shared dirty workspace; each session's [`Overlay`] shares
    /// it and clears its own key's sub-range at settle.
    ///
    /// [`Overlay`]: crate::state::overlay::Overlay
    dirty: Arc<DirtyStore>,
    dedup: B::Dedup,
    loader: L,
    registry: Arc<CollectionDefRegistry>,
    segment_id: SegmentId,
    dedup_ttl: CompactDuration,
    checks: B::Checks,
    routes: TopicRoutes<B::Publications>,
}

/// Owns a partition's cell store, dedup store, dirty workspace, and loader.
/// Creates per-event [`KeyedStateSession`]s that share these resources.
/// `B` selects the `StateBackend` bundle; `L` selects the loader.
pub struct StateManager<B, L>
where
    B: StateBackend,
{
    inner: Arc<StateManagerInner<B, L>>,
}

impl<B, L> Clone for StateManager<B, L>
where
    B: StateBackend,
{
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

impl<B, L> PartitionStateManager for StateManager<B, L>
where
    B: StateBackend,
    L: Clone + Send + Sync + 'static,
{
    type Session = KeyedStateSession<B, L>;

    fn session(
        &self,
        key: Key,
        event: EventRef,
        termination: TerminationWatch,
    ) -> EventStateScope<Self::Session> {
        let queue = self.inner.publisher.get();
        let target = queue.map(|q| (q.clone(), key.clone(), event));
        let session = KeyedStateSession::<B, L>::new(SessionParts {
            cell: self.inner.cell.clone(),
            dirty: self.inner.dirty.clone(),
            dedup: self.inner.dedup.clone(),
            loader: self.inner.loader.clone(),
            registry: self.inner.registry.clone(),
            state_key: StateKey::new(self.inner.segment_id, key),
            event,
            dedup_ttl: self.inner.dedup_ttl,
            checks: self.inner.checks.clone(),
            routes: self.inner.routes.clone(),
            termination,
        });
        if let Some(target) = target {
            let gate = session.attempt_view().gate();
            gate.publisher.get_or_init(|| target);
        }
        EventStateScope::new(session)
    }

    async fn recover<T: TriggerStore>(
        &self,
        timers: &TimerManager<T>,
        shutdown: &watch::Receiver<ShutdownPhase>,
    ) -> Result<Option<JoinHandle<()>>, StateAccessError> {
        let inner = &self.inner;
        let segment = inner.segment_id;
        let db = &inner.dedup;
        let (version, store) = timers.acquired_segment();
        let saved = db.pending(segment, None).await.map_err(failed)?;
        let bytes = if version == SegmentVersion::V6 {
            saved.ok_or_else(|| StateAccessError::Store {
                message: format!("Missing pending sends row for segment {segment}"),
                category: ErrorCategory::Transient,
            })?
        } else {
            // A retry can find a row from an interrupted upgrade.
            let bytes = match saved {
                Some(bytes) => bytes,
                None => db
                    .pending(segment, Some(&[]))
                    .await
                    .map_err(failed)?
                    .ok_or(StateAccessError::Unavailable)?,
            };
            store.confirm_sends().await.map_err(failed)?;
            bytes
        };
        if !bytes.is_empty() {
            let decision: Decision = rmp_serde::from_slice(&bytes).map_err(failed)?;
            if let Some(replay) = inspect(&inner.pool, decision.1, shutdown).await? {
                for (key, stage, _) in &decision.0 {
                    if let Some(stage) = stage {
                        let state = StateKey::new(segment, key.clone());
                        finish_stage(&inner.cell, state, stage, replay.records.is_empty()).await?;
                    }
                }
                inner
                    .pool
                    .resend(db, segment, &decision.0, &replay.records, shutdown)
                    .await?;
            }
            let mut scope = AdmissionScope::new(shutdown);
            scope.required = true;
            for (key, _, sources) in &decision.0 {
                for source in sources {
                    self.retire_source(key, *source, from_ref(source), &[], timers, &scope)
                        .await
                        .map_err(|_| StateAccessError::Terminated)?;
                }
            }
            db.pending(segment, Some(&[])).await.map_err(failed)?;
        }
        if !inner.selected {
            return Ok(None);
        }
        let (publisher, worker) = inner.pool.start(db.clone(), segment, shutdown.clone());
        inner
            .publisher
            .set(publisher)
            .map_err(|_| StateAccessError::Terminated)?;
        Ok(Some(worker))
    }

    async fn admit<T>(
        &self,
        key: Key,
        timers: &TimerManager<T>,
        shutdown: &watch::Receiver<ShutdownPhase>,
    ) -> Admission
    where
        T: TriggerStore,
    {
        // An interrupted worker leaves the decision for the next owner.
        if self.inner.publisher.get().is_some_and(Publisher::stopped) {
            return Admission::Abandoned;
        }
        let scope = AdmissionScope::new(shutdown);
        match admission_step(&scope, &key, "read the admission check", None, || {
            self.inner.checks.contains(&key)
        })
        .await
        {
            Ok(Some(true)) => return Admission::Fresh,
            Ok(Some(false) | None) => {}
            Err(admission) => return admission,
        }
        if let Err(admission) = self.admit_unchecked(&key, timers, &scope).await {
            return admission;
        }
        match admission_step(&scope, &key, "record the admission check", None, || {
            self.inner.checks.mark(&key)
        })
        .await
        {
            Ok(_) => Admission::Fresh,
            Err(admission) => admission,
        }
    }
}

#[cfg(test)]
pub(crate) fn test_manager<S: CellStore, D: DeduplicationStore, L, K: AdmissionChecks>(
    cell: S,
    dedup: D,
    registry: Arc<CollectionDefRegistry>,
    segment_id: SegmentId,
    checks: K,
    loader: L,
) -> StateManager<PartitionBackend<D, MemoryDescriptorIdentityStore, S, K, MemoryPublicationStore>, L>
{
    use rdkafka::ClientConfig;
    StateManager {
        inner: Arc::new(StateManagerInner {
            cell,
            pool: Pool::new(ClientConfig::new(), 2, 1024),
            publisher: OnceLock::new(),
            selected: false,
            dirty: Arc::new(DirtyStore::new()),
            dedup,
            loader,
            registry,
            segment_id,
            dedup_ttl: CompactDuration::new(30),
            checks,
            routes: TopicRoutes::Unpublished,
        }),
    }
}
