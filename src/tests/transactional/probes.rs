//! Probes around the coordinator: a decision store that counts its writes and
//! can lose the acknowledgment of a decision, and a transactional wrapper that
//! counts prepares and signals each awaited abort.

use super::broker::Owner;
use crate::batch::{CancelSignal, Sends, Weight};
use crate::coordinator::{Completes, SessionStage, Transactional, Undecided};
use crate::decision::SegmentKey;
use crate::decision::store::{DecisionStore, MemoryDecisionStore, Stored};
use crate::error::{ClassifyError, ErrorCategory};
use crate::state::session::sealed::{MarkerIdentity, Persisted, StateLifecycle};
use bytes::Bytes;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use thiserror::Error;
use tokio::sync::Notify;

/// The memory decision store of one test. Clones share it.
#[derive(Clone, Default)]
pub(super) struct Decisions {
    inner: MemoryDecisionStore,
    writes: Arc<AtomicUsize>,
    /// While set, a decision lands but its acknowledgment is lost, and the
    /// owner loses the partition.
    losing: Arc<AtomicBool>,
    owner: Owner,
}

/// A wrapper that observes the calls into a coordinator. Clones share the
/// observations.
#[derive(Clone)]
pub(super) struct Watched<T> {
    inner: T,
    seen: Arc<Seen>,
}

/// The observations of a [`Watched`] coordinator.
#[derive(Default)]
pub(super) struct Seen {
    prepares: AtomicUsize,
    /// Notified when a caller awaits an abort.
    aborting: Notify,
    /// The awaited aborts that ended.
    aborts: AtomicUsize,
}

/// The acknowledgment of a write was lost.
#[derive(Debug, Error)]
#[error("the test store lost the acknowledgment of a write")]
pub(super) struct Lost;

impl Decisions {
    /// A store for the partition of `owner`.
    pub(super) fn new(owner: Owner) -> Self {
        Self {
            owner,
            ..Self::default()
        }
    }

    /// The count of the writes that reached the store.
    pub(super) fn writes(&self) -> usize {
        self.writes.load(Ordering::SeqCst)
    }

    /// Loses the acknowledgment of each later decision, and revokes the
    /// partition at that write.
    pub(super) fn lose_decisions(&self) {
        self.losing.store(true, Ordering::SeqCst);
    }
}

impl DecisionStore for Decisions {
    type Error = Lost;

    async fn read(&self, key: SegmentKey) -> Result<Stored, Lost> {
        self.inner.read(key).await.map_err(|never| match never {})
    }

    async fn write(&self, key: SegmentKey, pending: Bytes) -> Result<(), Lost> {
        self.writes.fetch_add(1, Ordering::SeqCst);
        let decides = !pending.is_empty();
        self.inner
            .write(key, pending)
            .await
            .map_err(|never| match never {})?;
        if decides && self.losing.load(Ordering::SeqCst) {
            self.owner.revoke();
            return Err(Lost);
        }
        Ok(())
    }
}

impl ClassifyError for Lost {
    fn classify_error(&self) -> ErrorCategory {
        ErrorCategory::Transient
    }
}

impl<T> Watched<T> {
    /// Observes `inner`.
    pub(super) fn new(inner: T) -> Self {
        Self {
            inner,
            seen: Arc::default(),
        }
    }

    /// The observed coordinator.
    pub(super) fn inner(&self) -> &T {
        &self.inner
    }

    /// The observations, which every clone shares.
    pub(super) fn seen(&self) -> Arc<Seen> {
        self.seen.clone()
    }
}

impl Seen {
    /// The count of the prepares.
    pub(super) fn prepares(&self) -> usize {
        self.prepares.load(Ordering::SeqCst)
    }

    /// Completes when a caller awaits an abort.
    pub(super) async fn aborting(&self) {
        self.aborting.notified().await;
    }

    /// The count of the awaited aborts that ended.
    pub(super) fn aborts(&self) -> usize {
        self.aborts.load(Ordering::SeqCst)
    }
}

impl<T: Transactional> Transactional for Watched<T> {
    type Committed = T::Committed;
    type Decided = T::Decided;
    type Error = T::Error;
    type Prepared = T::Prepared;

    fn call_limit(&self) -> Option<Weight> {
        self.inner.call_limit()
    }

    fn prepare<'a>(
        &'a self,
        sends: Sends,
        cancel: CancelSignal<'a>,
    ) -> Result<impl Future<Output = Result<T::Prepared, T::Error>> + Send + 'a, Sends> {
        self.seen.prepares.fetch_add(1, Ordering::SeqCst);
        self.inner.prepare(sends, cancel)
    }

    async fn abort(&self, prepared: T::Prepared) {
        self.seen.aborting.notify_one();
        self.inner.abort(prepared).await;
        self.seen.aborts.fetch_add(1, Ordering::SeqCst);
    }

    fn decide<'a, L>(
        &'a self,
        prepared: T::Prepared,
        session: &'a L,
        stage: &'a SessionStage<L>,
        completes: Completes<'a>,
    ) -> impl Future<Output = Result<T::Decided, Undecided>> + Send + 'a
    where
        L: StateLifecycle + MarkerIdentity,
    {
        self.inner.decide(prepared, session, stage, completes)
    }

    fn commit<'a>(
        &'a self,
        decided: T::Decided,
        promoted: &'a Persisted,
    ) -> impl Future<Output = Option<T::Committed>> + Send + 'a {
        self.inner.commit(decided, promoted)
    }

    fn retire(&self, committed: T::Committed) -> impl Future<Output = ()> + Send + '_ {
        self.inner.retire(committed)
    }
}
