//! The store doubles of the first owner, which count the steps that it
//! passes and stall the injected one, as at a crash.

use std::future::pending;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use strum::{EnumCount, VariantArray};
use uuid::Uuid;

use super::Crash;
use crate::consumer::middleware::deduplication::{DeduplicationStore, MemoryDeduplicationStore};
use crate::consumer::middleware::defer::message::store::memory::MemoryMessageDeferStore;
use crate::consumer::middleware::defer::message::store::{
    MessageDeferStore, MessageRetryCompletionResult,
};
use crate::{Key, Offset};

/// A store step of a reload or a reload run where the first owner can stall.
#[derive(Clone, Copy, Debug, PartialEq, Eq, EnumCount, VariantArray)]
pub(super) enum Point {
    /// The read of the queue head, before the call.
    Read,
    /// The read of the offsets of a run after its head, after the head loads.
    Slice,
    /// The dedup record of a message, which settle or admission writes.
    Record,
    /// The removal of a completed prefix, before it runs.
    Remove,
    /// The removal of a completed prefix, after it ran.
    Removed,
}

/// Counts each store step that an owner passes, and stalls the owner forever
/// at the injected occurrence. It records that the owner stopped there. It
/// holds the whole injected `Crash`, so that [`Gate::stopped`] gives the
/// fault that [`Stop`](super::owner::Stop) compares.
#[derive(Debug)]
pub(super) struct Gate {
    injected: Crash,
    passed: [AtomicUsize; Point::COUNT],
    stopped: AtomicBool,
    /// The offsets that the slice reads returned.
    rows: AtomicUsize,
    /// The dedup reads.
    exists: AtomicUsize,
}

/// Counts the offsets that a slice read adds to `into`.
struct Rows<'a, T> {
    into: &'a mut T,
    rows: &'a AtomicUsize,
}

/// A defer store whose steps pass a [`Gate`].
#[derive(Clone)]
pub(super) struct Crashing {
    pub(super) inner: MemoryMessageDeferStore,
    pub(super) gate: Arc<Gate>,
}

/// A dedup store whose inserts pass the [`Point::Record`] step of a [`Gate`].
#[derive(Clone)]
pub(super) struct CrashingDedup {
    pub(super) inner: MemoryDeduplicationStore,
    pub(super) gate: Arc<Gate>,
}

impl Gate {
    /// A gate that stalls at the step of the `injected` crash, if it has one.
    pub(super) fn new(injected: Crash) -> Arc<Self> {
        Arc::new(Self {
            injected,
            passed: Default::default(),
            stopped: AtomicBool::new(false),
            rows: AtomicUsize::new(0),
            exists: AtomicUsize::new(0),
        })
    }

    /// How many times an owner reached `point`.
    pub(super) fn passed(&self, point: Point) -> usize {
        self.passed[point as usize].load(Ordering::SeqCst)
    }

    /// The offsets that the slice reads returned.
    pub(super) fn rows(&self) -> usize {
        self.rows.load(Ordering::SeqCst)
    }

    /// The dedup reads.
    pub(super) fn exists(&self) -> usize {
        self.exists.load(Ordering::SeqCst)
    }

    /// The injected crash, once an owner stalled at it.
    pub(super) fn stopped(&self) -> Option<Crash> {
        self.stopped.load(Ordering::SeqCst).then_some(self.injected)
    }

    /// Counts one pass of `point`. Never returns at the injected occurrence.
    async fn pass(&self, point: Point) {
        let occurrence = self.passed[point as usize].fetch_add(1, Ordering::SeqCst) + 1;
        if self.injected == Crash::Stall(point, occurrence) {
            self.stopped.store(true, Ordering::SeqCst);
            pending::<()>().await;
        }
    }
}

impl MessageDeferStore for Crashing {
    type Error = <MemoryMessageDeferStore as MessageDeferStore>::Error;

    async fn defer_first_message(&self, key: &Key, offset: Offset) -> Result<(), Self::Error> {
        self.inner.defer_first_message(key, offset).await
    }

    async fn complete_through(
        &self,
        key: &Key,
        through: Offset,
        retry_count: u32,
    ) -> Result<MessageRetryCompletionResult, Self::Error> {
        self.gate.pass(Point::Remove).await;
        let result = self.inner.complete_through(key, through, retry_count).await;
        self.gate.pass(Point::Removed).await;
        result
    }

    async fn get_next_deferred_message(
        &self,
        key: &Key,
    ) -> Result<Option<(Offset, u32)>, Self::Error> {
        self.gate.pass(Point::Read).await;
        self.inner.get_next_deferred_message(key).await
    }

    async fn append_deferred_message(&self, key: &Key, offset: Offset) -> Result<(), Self::Error> {
        self.inner.append_deferred_message(key, offset).await
    }

    async fn offsets_after(
        &self,
        key: &Key,
        after: Offset,
        limit: NonZeroUsize,
        into: &mut (impl Extend<Offset> + Send),
    ) -> Result<(), Self::Error> {
        self.gate.pass(Point::Slice).await;
        let rows = &self.gate.rows;
        let mut into = Rows { into, rows };
        self.inner.offsets_after(key, after, limit, &mut into).await
    }

    async fn set_retry_count(&self, key: &Key, retry_count: u32) -> Result<(), Self::Error> {
        self.inner.set_retry_count(key, retry_count).await
    }

    async fn delete_key(&self, key: &Key) -> Result<(), Self::Error> {
        self.inner.delete_key(key).await
    }
}

impl<T: Extend<Offset>> Extend<Offset> for Rows<'_, T> {
    fn extend<I: IntoIterator<Item = Offset>>(&mut self, offsets: I) {
        let rows = self.rows;
        let counted = offsets.into_iter().inspect(|_| {
            rows.fetch_add(1, Ordering::SeqCst);
        });
        self.into.extend(counted);
    }
}

impl DeduplicationStore for CrashingDedup {
    type Error = <MemoryDeduplicationStore as DeduplicationStore>::Error;

    async fn exists(&self, id: Uuid) -> Result<bool, Self::Error> {
        self.gate.exists.fetch_add(1, Ordering::SeqCst);
        self.inner.exists(id).await
    }

    async fn insert(&self, id: Uuid) -> Result<(), Self::Error> {
        self.gate.pass(Point::Record).await;
        self.inner.insert(id).await
    }
}
