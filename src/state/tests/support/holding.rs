//! Deterministic response gates for state-store concurrency tests.

use super::*;
use crate::state::cell_key::CellRef;
use crate::state::marker::MarkerState;

#[derive(Clone)]
pub(crate) struct HoldingCellStore<S> {
    inner: S,
    holds: Arc<Holds>,
}

#[derive(Default)]
pub(crate) struct Holds {
    read: Hold,
    stage: Hold,
    write_resolved: Hold,
    commit_provisional: Hold,
    promotions: scc::HashMap<StateName, Arc<Hold>, ahash::RandomState>,
}

#[derive(Default)]
pub(crate) struct Hold {
    armed: AtomicUsize,
    entered: Notify,
    release: Notify,
    landed: AtomicUsize,
}

impl Hold {
    pub(crate) fn arm(&self, n: usize) {
        self.armed.store(n, Ordering::Relaxed);
    }

    pub(crate) async fn entered(&self) {
        self.entered.notified().await;
    }

    pub(crate) fn release(&self) {
        self.release.notify_one();
    }

    pub(crate) fn landed(&self) -> usize {
        self.landed.load(Ordering::Relaxed)
    }

    async fn pass<T>(&self, inner: impl Future<Output = T>) -> T {
        let out = inner.await;
        self.landed.fetch_add(1, Ordering::Relaxed);
        self.park().await;
        out
    }

    /// Parks until [`Self::release`] when the hold is armed.
    pub(crate) async fn park(&self) {
        let parked = self
            .armed
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_sub(1))
            .is_ok();
        if parked {
            self.entered.notify_one();
            self.release.notified().await;
        }
    }
}

impl<S> HoldingCellStore<S> {
    pub(crate) fn new(inner: S) -> Self {
        Self {
            inner,
            holds: Arc::new(Holds::default()),
        }
    }

    pub(crate) fn holds(&self) -> Arc<Holds> {
        self.holds.clone()
    }
}

impl Holds {
    pub(crate) fn read(&self) -> &Hold {
        &self.read
    }

    /// Parks each `write_provisional` before it reaches the inner store.
    pub(crate) fn stage(&self) -> &Hold {
        &self.stage
    }

    pub(crate) fn write_resolved(&self) -> &Hold {
        &self.write_resolved
    }

    /// Parks after the inner `commit_provisional` of any collection.
    pub(crate) fn commit_provisional(&self) -> &Hold {
        &self.commit_provisional
    }

    /// The gate of the collection `name`. It parks a `commit_provisional`
    /// of that collection before the call reaches the inner store, so the
    /// promotion of each collection waits independently. A section clear of
    /// the collection is part of that call.
    pub(crate) fn promotion(&self, name: &StateName) -> Arc<Hold> {
        self.promotions
            .entry_sync(name.clone())
            .or_default()
            .get()
            .clone()
    }
}

impl<S: CellBackend> CellBackend for HoldingCellStore<S> {
    type Error = S::Error;
}

impl<S: CellRead<P>, P: Projection> CellRead<P> for HoldingCellStore<S> {
    async fn read<'a>(
        &'a self,
        collection: &'a CollectionId,
        cell: CellRef<'a>,
    ) -> Result<Durable<P>, Self::Error> {
        self.holds
            .read
            .pass(CellRead::<P>::read(&self.inner, collection, cell))
            .await
    }

    fn scan<'a>(
        &'a self,
        collection: &'a CollectionId,
        scan: Scan<'a>,
    ) -> impl Stream<Item = Result<(CellKey, P::Payload), Self::Error>> + Send + use<'a, S, P> {
        CellRead::<P>::scan(&self.inner, collection, scan)
    }
}

impl<S> CellStore for HoldingCellStore<S>
where
    S: CellStore,
{
    fn provisional_cell_at<'a>(
        &'a self,
        collection: &'a CollectionId,
        cell: &'a CellKey,
    ) -> impl Future<Output = Result<Option<ProvisionalCell>, Self::Error>> + Send + use<'a, S>
    {
        self.inner.provisional_cell_at(collection, cell)
    }

    fn provisional_many<'a>(
        &'a self,
        collection: &'a CollectionId,
        section: Section,
        batch: &'a CoordinateBatch,
    ) -> impl Future<Output = Result<CellBuffer<(Coordinate, ProvisionalCell)>, Self::Error>>
    + Send
    + use<'a, S> {
        provisional_point_loop(self, collection, section, batch)
    }

    async fn write_provisional<'a>(
        &'a self,
        collection: &'a CollectionRef,
        stage: ProvisionalStage<'a>,
    ) -> Result<(), Self::Error> {
        self.holds.stage.park().await;
        self.inner.write_provisional(collection, stage).await
    }

    async fn write_resolved<'a>(
        &'a self,
        collection: &'a CollectionRef,
        cells: &'a [(CellKey, Option<Bytes>)],
        clears: &'a [SectionClear],
    ) -> Result<(), Self::Error> {
        self.holds
            .write_resolved
            .pass(self.inner.write_resolved(collection, cells, clears))
            .await
    }

    fn mark_resolved<'a>(
        &'a self,
        collection: &'a CollectionRef,
        cells: &'a [CellKey],
    ) -> impl Future<Output = Result<(), Self::Error>> + Send + use<'a, S> {
        self.inner.mark_resolved(collection, cells)
    }

    async fn marker_state<'a>(
        &'a self,
        collection: &'a CollectionId,
    ) -> Result<MarkerState, Self::Error> {
        self.inner.marker_state(collection).await
    }

    async fn commit_provisional<'a>(
        &'a self,
        collection: &'a CollectionRef,
        marker: &'a EventMarker,
        writes: &'a [(CellKey, ProvisionalWrite)],
    ) -> Result<(), Self::Error> {
        let gate = self
            .holds
            .promotions
            .read_async(collection.id().name(), |_, gate| gate.clone())
            .await;
        if let Some(gate) = gate {
            gate.park().await;
        }
        self.holds
            .commit_provisional
            .pass(self.inner.commit_provisional(collection, marker, writes))
            .await
    }

    fn abort_provisional<'a>(
        &'a self,
        collection: &'a CollectionRef,
        writes: &'a [(CellKey, ProvisionalWrite)],
    ) -> impl Future<Output = Result<(), Self::Error>> + Send + use<'a, S> {
        self.inner.abort_provisional(collection, writes)
    }

    fn replace_evidence<'a>(
        &'a self,
        collection: &'a CollectionId,
        evidence: Option<&'a EventMarker>,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send + use<'a, S> {
        self.inner.replace_evidence(collection, evidence)
    }
}
