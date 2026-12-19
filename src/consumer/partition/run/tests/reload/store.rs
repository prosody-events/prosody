//! A defer store whose selected call stalls, as at a crash.

use std::future::pending;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use super::Crash;
use crate::consumer::middleware::defer::message::store::memory::MemoryMessageDeferStore;
use crate::consumer::middleware::defer::message::store::{
    MessageDeferStore, MessageRetryCompletionResult,
};
use crate::{Key, Offset};

/// A defer store whose selected call stalls, as at a crash.
#[derive(Clone)]
pub(super) struct Crashing {
    inner: MemoryMessageDeferStore,
    crash: Crash,
    reads: Arc<AtomicUsize>,
    slices: Arc<AtomicUsize>,
    removals: Arc<AtomicUsize>,
}

impl Crashing {
    pub(super) fn new(inner: MemoryMessageDeferStore, crash: Crash) -> Self {
        Self {
            inner,
            crash,
            reads: Arc::default(),
            slices: Arc::default(),
            removals: Arc::default(),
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
        let call = self.removals.fetch_add(1, Ordering::SeqCst) + 1;
        let stalls = |after| self.crash == Crash::Remove { at: call, after };
        if stalls(false) {
            pending::<()>().await;
        }
        let result = self.inner.complete_through(key, through, retry_count).await;
        if stalls(true) {
            pending::<()>().await;
        }
        result
    }

    async fn get_next_deferred_message(
        &self,
        key: &Key,
    ) -> Result<Option<(Offset, u32)>, Self::Error> {
        let call = self.reads.fetch_add(1, Ordering::SeqCst) + 1;
        if self.crash == Crash::Read(call) {
            pending::<()>().await;
        }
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
        let call = self.slices.fetch_add(1, Ordering::SeqCst) + 1;
        if self.crash == Crash::Slice(call) {
            pending::<()>().await;
        }
        self.inner.offsets_after(key, after, limit, into).await
    }

    async fn set_retry_count(&self, key: &Key, retry_count: u32) -> Result<(), Self::Error> {
        self.inner.set_retry_count(key, retry_count).await
    }

    async fn delete_key(&self, key: &Key) -> Result<(), Self::Error> {
        self.inner.delete_key(key).await
    }
}
