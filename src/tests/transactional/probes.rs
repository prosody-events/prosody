//! Probes around the coordinator: a decision store that counts its writes,
//! can lose the acknowledgment of a decision, and can park the clear of a
//! decision, and a transactional wrapper that counts the prepares and those
//! that succeeded, signals each commit request and each awaited abort, can
//! park each retire, and samples a dedup record when each Kafka commit returns.

use crate::SegmentId;
use crate::batch::{CancelSignal, Sends, Weight};
use crate::consumer::middleware::Recorded;
use crate::consumer::middleware::deduplication::DeduplicationStore;
use crate::consumer::middleware::deduplication::MemoryDeduplicationStore;
use crate::consumer::partition::Assignment;
use crate::coordinator::{Completes, Plan, Publishable, SessionStage, Transactional, Undecided};
use crate::decision::SegmentKey;
use crate::decision::store::{DecisionStore, MemoryDecisionStore, Stored};
use crate::error::{ClassifyError, ErrorCategory, Release};
use crate::producer::transaction::Ownership;
use crate::state::fanout::CollectionBudget;
use crate::state::manager::Recover;
use crate::state::session::sealed::{MarkerIdentity, StateLifecycle};
use crate::state::store::CellStore;
use crate::state::tests::support::Hold;
use crate::timers::TimerManager;
use crate::timers::store::TriggerStore;
use bytes::Bytes;
use parking_lot::Mutex;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use thiserror::Error;
use tokio::sync::{Notify, watch};
use uuid::Uuid;

/// The memory decision store of one test. Clones share it.
#[derive(Clone, Default)]
pub(super) struct Decisions {
    inner: MemoryDecisionStore,
    writes: Arc<AtomicUsize>,
    /// While set, a decision lands but its acknowledgment is lost, and the
    /// owner loses the partition.
    losing: Arc<AtomicBool>,
    /// While set, the store is down, and it refuses each write.
    down: Arc<AtomicBool>,
    /// Notified when the store refuses a write.
    refused: Arc<Notify>,
    /// Parks each clear of the segment row before it reaches the store.
    clearing: Arc<Hold>,
    owner: Assignment,
}

/// A wrapper that observes the calls into a coordinator. Clones share the
/// observations.
#[derive(Clone)]
pub(crate) struct Watched<T> {
    inner: T,
    seen: Arc<Seen>,
}

/// The observations of a [`Watched`] coordinator.
#[derive(Default)]
pub(crate) struct Seen {
    prepares: AtomicUsize,
    /// The count of the prepares that succeeded.
    prepared: watch::Sender<usize>,
    /// Notified when a caller awaits an abort.
    aborting: Notify,
    /// Notified when a caller requests the commit of a promoted member.
    committing: Notify,
    /// Parks each retire of a committed member before it reports.
    retiring: Hold,
    /// The awaited aborts that ended.
    aborts: AtomicUsize,
    /// The dedup store and the dedup id that each returned commit samples.
    witness: Mutex<Option<(MemoryDeduplicationStore, Uuid)>>,
    /// Whether the witness id had a record when each commit returned.
    recorded_at_commit: Mutex<Vec<bool>>,
}

/// The store did not acknowledge a write.
#[derive(Debug, Error)]
#[error("the test store did not acknowledge a write")]
pub(super) struct Lost;

impl Decisions {
    /// A store for the partition of `owner`.
    pub(super) fn new(owner: Assignment) -> Self {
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

    /// Sets whether the store is down.
    pub(super) fn set_down(&self, down: bool) {
        self.down.store(down, Ordering::SeqCst);
    }

    /// Waits for a write that the store refuses.
    pub(super) async fn refused(&self) {
        self.refused.notified().await;
    }

    /// The gate of each clear of the segment row, such as the retire of a
    /// batch.
    pub(super) fn clearing(&self) -> &Hold {
        &self.clearing
    }
}

impl DecisionStore for Decisions {
    type Error = Lost;

    async fn read(&self, key: SegmentKey) -> Result<Stored, Lost> {
        self.inner.read(key).await.map_err(|never| match never {})
    }

    async fn write(&self, key: SegmentKey, pending: Bytes) -> Result<(), Lost> {
        self.writes.fetch_add(1, Ordering::SeqCst);
        if self.down.load(Ordering::SeqCst) {
            self.refused.notify_one();
            return Err(Lost);
        }
        let decides = !pending.is_empty();
        if !decides {
            self.clearing.park().await;
        }
        self.inner
            .write(key, pending)
            .await
            .map_err(|never| match never {})?;
        if decides && self.losing.load(Ordering::SeqCst) {
            self.owner.relinquish();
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
    pub(crate) fn new(inner: T) -> Self {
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
    pub(crate) fn seen(&self) -> Arc<Seen> {
        self.seen.clone()
    }
}

impl Seen {
    /// The count of the prepares.
    pub(super) fn prepares(&self) -> usize {
        self.prepares.load(Ordering::SeqCst)
    }

    /// Waits until `count` prepares succeeded. Returns `false` if the count
    /// can no longer change.
    pub(super) async fn prepared(&self, count: usize) -> bool {
        let mut prepared = self.prepared.subscribe();
        prepared
            .wait_for(|prepared| *prepared >= count)
            .await
            .is_ok()
    }

    /// Completes when a caller requests the commit of a promoted member.
    pub(super) async fn committing(&self) {
        self.committing.notified().await;
    }

    /// The gate of each retire of a committed member. It parks the retire
    /// after the dedup records and before the member reports to its batch.
    pub(super) fn retiring(&self) -> &Hold {
        &self.retiring
    }

    /// Completes when a caller awaits an abort.
    pub(super) async fn aborting(&self) {
        self.aborting.notified().await;
    }

    /// The count of the awaited aborts that ended.
    pub(crate) fn aborts(&self) -> usize {
        self.aborts.load(Ordering::SeqCst)
    }

    /// Samples whether `dedup` records `id` when each later commit returns.
    pub(super) fn witness(&self, dedup: MemoryDeduplicationStore, id: Uuid) {
        *self.witness.lock() = Some((dedup, id));
    }

    /// Whether the witness id had a record when each commit returned, in
    /// return order.
    pub(super) fn recorded_at_commit(&self) -> Vec<bool> {
        self.recorded_at_commit.lock().clone()
    }
}

/// Recovery delegates to the observed coordinator.
impl<T, C, D> Recover<C, D> for Watched<T>
where
    T: Recover<C, D>,
    C: CellStore,
    D: DeduplicationStore,
{
    type Error = T::Error;

    fn recover<'a, S: TriggerStore>(
        &'a self,
        cell: &'a C,
        segment: SegmentId,
        dedup: &'a D,
        timers: &'a TimerManager<S>,
    ) -> impl Future<Output = Result<(), T::Error>> + Send + 'a {
        self.inner.recover(cell, segment, dedup, timers)
    }
}

impl<T: Transactional> Transactional for Watched<T> {
    type Committed = T::Committed;
    type Decided = T::Decided;
    type Error = T::Error;
    type Prepared = T::Prepared;

    fn budget(&self) -> CollectionBudget {
        self.inner.budget()
    }

    fn call_limit(&self) -> Option<Weight> {
        self.inner.call_limit()
    }

    fn released(&self) -> Option<Release> {
        self.inner.released()
    }

    fn prepare<'a, L: StateLifecycle>(
        &'a self,
        sends: Sends,
        session: &'a L,
        plan: Plan,
        cancel: CancelSignal<'a>,
    ) -> Result<impl Future<Output = Result<T::Prepared, T::Error>> + Send + 'a, Sends> {
        self.seen.prepares.fetch_add(1, Ordering::SeqCst);
        let prepare = self.inner.prepare(sends, session, plan, cancel)?;
        Ok(async move {
            let prepared = prepare.await;
            if prepared.is_ok() {
                self.seen.prepared.send_modify(|prepared| *prepared += 1);
            }
            prepared
        })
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

    fn commit(
        &self,
        publishable: Publishable<T::Decided>,
    ) -> impl Future<Output = Option<T::Committed>> + Send + '_ {
        self.seen.committing.notify_one();
        let commit = self.inner.commit(publishable);
        async move {
            let committed = commit.await;
            let witness = self.seen.witness.lock().clone();
            if let Some((dedup, id)) = witness {
                let recorded = matches!(dedup.exists(id).await, Ok(true));
                self.seen.recorded_at_commit.lock().push(recorded);
            }
            committed
        }
    }

    fn retire<'a>(
        &'a self,
        committed: T::Committed,
        recorded: &'a Recorded,
    ) -> impl Future<Output = ()> + Send + 'a {
        let retire = self.inner.retire(committed, recorded);
        async move {
            self.seen.retiring.park().await;
            retire.await;
        }
    }
}
