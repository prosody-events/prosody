//! A cell store that fails chosen operations on purpose.

use super::*;

/// Which surface a [`FailingCellStore`] poisons, and for what target.
#[derive(Clone)]
pub(crate) enum Poison {
    /// Rejects the marker read before any handler can start.
    MarkerRead(ErrorCategory),
    /// Rejects promotes for one collection with the given error category.
    Collection(StateName, ErrorCategory),
    /// Rejects stage writes for one collection with the given error category.
    WriteProvisional(StateName, ErrorCategory),
    /// Rejects evidence replacements for one collection with the given error
    /// category.
    Evidence(StateName, ErrorCategory),
    /// Rejects direct writes for one collection with the given error category.
    WriteResolved(StateName, ErrorCategory),
    /// Rejects selected coordinates during projected reads.
    /// The default batch read propagates the first coordinate error and
    /// publishes nothing.
    Read(BTreeMap<u8, ErrorCategory>),
    /// Fires the inner poison for this many matching operations, then
    /// disarms the slot.
    Limited(Box<Poison>, u32),
    /// Crashes the next promote of each named collection at its [`Cut`].
    /// The promote runs its prefix on the inner store, takes the cut, and
    /// fails as `Transient`.
    Cuts(BTreeMap<StateName, Cut>),
}

/// One operation that a [`Poison`] can reject.
#[derive(Clone, Copy)]
enum Op<'a> {
    MarkerRead,
    Promote(&'a StateName),
    Stage(&'a StateName),
    Evidence(&'a StateName),
    WriteResolved(&'a StateName),
    Read(CellRef<'a>),
}

impl Poison {
    /// The category this poison injects into `op`, if it targets it.
    fn category(&self, op: Op<'_>) -> Option<ErrorCategory> {
        match (self, op) {
            (Self::MarkerRead(category), Op::MarkerRead) => Some(*category),
            (Self::Collection(name, category), Op::Promote(target))
            | (Self::WriteProvisional(name, category), Op::Stage(target))
            | (Self::Evidence(name, category), Op::Evidence(target))
            | (Self::WriteResolved(name, category), Op::WriteResolved(target))
                if name == target =>
            {
                Some(*category)
            }
            (Self::Read(targets), Op::Read(cell)) => targets.get(&cell.coordinate[0]).copied(),
            (Self::Limited(inner, _), op) => inner.category(op),
            _ => None,
        }
    }
}

/// A runtime-armable poison slot shared by a [`FailingCellStore`], its
/// clones, and the trace runner: `None` delegates cleanly.
pub(crate) type PoisonHandle = Arc<parking_lot::Mutex<Option<Poison>>>;

/// Rejects selected stage, promote, direct-write, or read operations.
/// The shared [`PoisonHandle`] selects the operation and error category.
#[derive(Clone)]
pub(crate) struct FailingCellStore<S> {
    inner: S,
    poison: PoisonHandle,
}

impl<S> FailingCellStore<S> {
    /// Wraps `inner`, poisoning `write_provisional` with `category` for the
    /// `poison` collection — the stage path (`mark_resolved` stays healthy).
    pub(crate) fn failing_write_provisional(
        inner: S,
        poison: StateName,
        category: ErrorCategory,
    ) -> Self {
        Self::armed(inner, Poison::WriteProvisional(poison, category))
    }

    /// Rejects reads for each coordinate in `cells` with its assigned error
    /// category.
    pub(crate) fn failing_read(inner: S, cells: BTreeMap<u8, ErrorCategory>) -> Self {
        Self::armed(inner, Poison::Read(cells))
    }

    /// Wraps `inner` around a shared runtime `poison` slot — the trace
    /// runner's constructor, re-wrapping each crash-rebuilt store around one
    /// handle.
    pub(crate) fn with_handle(inner: S, poison: PoisonHandle) -> Self {
        Self { inner, poison }
    }

    fn armed(inner: S, poison: Poison) -> Self {
        Self::with_handle(inner, Arc::new(parking_lot::Mutex::new(Some(poison))))
    }

    /// Arms (`Some`) or disarms (`None`) the shared poison slot for
    /// subsequent ops on every clone sharing the handle.
    pub(crate) fn set_poison(&self, poison: Option<Poison>) {
        *self.poison.lock() = poison;
    }

    /// The armed cut of `collection`, if any.
    fn cut(&self, collection: &StateName) -> Option<Cut> {
        match self.poison.lock().as_ref() {
            Some(Poison::Cuts(cuts)) => cuts.get(collection).copied(),
            _ => None,
        }
    }

    /// Takes the cut of `collection` after its prefix finished.
    fn take_cut(&self, collection: &StateName) {
        if let Some(Poison::Cuts(cuts)) = self.poison.lock().as_mut() {
            cuts.remove(collection);
        }
    }

    /// Injects the armed poison into `op`. A limited poison counts each
    /// injection and disarms after its last one.
    fn fire<E: Error>(&self, op: Op<'_>) -> Result<(), FailCellError<E>> {
        let mut slot = self.poison.lock();
        let Some(category) = slot.as_ref().and_then(|poison| poison.category(op)) else {
            return Ok(());
        };
        if let Some(Poison::Limited(_, remaining)) = slot.as_mut() {
            *remaining = remaining.saturating_sub(1);
            if *remaining == 0 {
                *slot = None;
            }
        }
        Err(FailCellError::Poison(category))
    }
}

/// Error of a [`FailingCellStore`]: the injected poison (with its category), or
/// a delegated inner error.
#[derive(Debug, thiserror::Error)]
pub(crate) enum FailCellError<E>
where
    E: Error + 'static,
{
    /// An armed poison targeted the operation. The category is the one the
    /// wrapper injects.
    #[error("cell-store poison ({0:?})")]
    Poison(ErrorCategory),

    /// A delegated inner-store error.
    #[error(transparent)]
    Inner(#[from] E),
}

impl<E> ClassifyError for FailCellError<E>
where
    E: ClassifyError + Error + 'static,
{
    fn classify_error(&self) -> ErrorCategory {
        match self {
            Self::Poison(category) => *category,
            Self::Inner(e) => e.classify_error(),
        }
    }
}

impl<S: CellBackend> CellBackend for FailingCellStore<S> {
    type Error = FailCellError<S::Error>;
}

impl<S: CellRead<P>, P: Projection> CellRead<P> for FailingCellStore<S> {
    async fn read<'a>(
        &'a self,
        collection: &'a CollectionId,
        cell: CellRef<'a>,
    ) -> Result<Durable<P>, Self::Error> {
        self.fire(Op::Read(cell))?;
        CellRead::<P>::read(&self.inner, collection, cell)
            .await
            .map_err(FailCellError::Inner)
    }

    fn scan<'a>(
        &'a self,
        collection: &'a CollectionId,
        scan: Scan<'a>,
    ) -> impl Stream<Item = Result<(CellKey, P::Payload), Self::Error>> + Send + use<'a, S, P> {
        CellRead::<P>::scan(&self.inner, collection, scan)
            .map(|item| item.map_err(FailCellError::Inner))
    }
}

impl<S> CellStore for FailingCellStore<S>
where
    S: CellStore,
{
    async fn provisional_cell_at<'a>(
        &'a self,
        collection: &'a CollectionId,
        cell: &'a CellKey,
    ) -> Result<Option<ProvisionalCell>, Self::Error> {
        self.inner
            .provisional_cell_at(collection, cell)
            .await
            .map_err(FailCellError::Inner)
    }

    async fn provisional_many<'a>(
        &'a self,
        collection: &'a CollectionId,
        section: Section,
        batch: &'a CoordinateBatch,
    ) -> Result<CellBuffer<(Coordinate, ProvisionalCell)>, Self::Error> {
        // A poisoned collection fails `Ready(Err)` on the first poll (the
        // overlap-precedence test's cell-read leg). Otherwise inherit the inner
        // store's survivors through this wrapper's `provisional_cell_at` (which
        // wraps the inner error).
        provisional_point_loop(self, collection, section, batch).await
    }

    async fn write_provisional<'a>(
        &'a self,
        collection: &'a CollectionRef,
        stage: ProvisionalStage<'a>,
    ) -> Result<(), Self::Error> {
        self.fire(Op::Stage(collection.id().name()))?;
        self.inner
            .write_provisional(collection, stage)
            .await
            .map_err(FailCellError::Inner)
    }

    async fn write_resolved<'a>(
        &'a self,
        collection: &'a CollectionRef,
        cells: &'a [(CellKey, Option<Bytes>)],
        clears: &'a [SectionClear],
    ) -> Result<(), Self::Error> {
        self.fire(Op::WriteResolved(collection.id().name()))?;
        self.inner
            .write_resolved(collection, cells, clears)
            .await
            .map_err(FailCellError::Inner)
    }

    async fn mark_resolved<'a>(
        &'a self,
        collection: &'a CollectionRef,
        cells: &'a [CellKey],
    ) -> Result<(), Self::Error> {
        self.fire(Op::Promote(collection.id().name()))?;
        self.inner
            .mark_resolved(collection, cells)
            .await
            .map_err(FailCellError::Inner)
    }

    async fn marker_state<'a>(
        &'a self,
        collection: &'a CollectionId,
    ) -> Result<MarkerState, Self::Error> {
        self.fire(Op::MarkerRead)?;
        self.inner
            .marker_state(collection)
            .await
            .map_err(FailCellError::Inner)
    }

    async fn commit_provisional<'a>(
        &'a self,
        collection: &'a CollectionRef,
        marker: &'a EventMarker,
        writes: &'a [(CellKey, ProvisionalWrite)],
    ) -> Result<(), Self::Error> {
        // A settle arriving via the admission's marker leg routes through the
        // inner store's `mark_resolved` on the *inner* store, bypassing the
        // poison on this wrapper's `mark_resolved`. Re-check the poison here so
        // a promote poison still fires on the batch settle.
        let name = collection.id().name();
        self.fire(Op::Promote(name))?;
        if let Some(cut) = self.cut(name) {
            cut.apply(&self.inner, collection, marker, writes).await?;
            self.take_cut(name);
            return Err(FailCellError::Poison(ErrorCategory::Transient));
        }
        self.inner
            .commit_provisional(collection, marker, writes)
            .await
            .map_err(FailCellError::Inner)
    }

    async fn abort_provisional<'a>(
        &'a self,
        collection: &'a CollectionRef,
        writes: &'a [(CellKey, ProvisionalWrite)],
    ) -> Result<(), Self::Error> {
        self.inner
            .abort_provisional(collection, writes)
            .await
            .map_err(FailCellError::Inner)
    }

    async fn replace_evidence<'a>(
        &'a self,
        collection: &'a CollectionId,
        evidence: Option<&'a EventMarker>,
    ) -> Result<(), Self::Error> {
        self.fire(Op::Evidence(collection.name()))?;
        self.inner
            .replace_evidence(collection, evidence)
            .await
            .map_err(FailCellError::Inner)
    }
}
