//! Test-only fault seams for the cell cache.

use super::FjallCellCacheError;
use std::future::poll_fn;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::task::Poll;
use tokio::task::yield_now;

/// Faults a test injects into one cache and its clones.
#[derive(Clone, Default)]
pub(crate) struct Faults {
    puts: Arc<AtomicBool>,
    deletes: Arc<AtomicU64>,
    reads: Arc<AtomicBool>,
    probes: Arc<AtomicU64>,
    pause_fill: Arc<AtomicBool>,
}

impl Faults {
    /// Stop an ingestion read after the durable lookup and before publication.
    pub(crate) async fn pause_at_fill(&self, mut read: Pin<&mut impl Future>) {
        self.pause_fill.store(true, Ordering::Relaxed);
        poll_fn(|cx| {
            assert!(read.as_mut().poll(cx).is_pending());
            if self.pause_fill.load(Ordering::Relaxed) {
                Poll::Pending
            } else {
                Poll::Ready(())
            }
        })
        .await;
    }

    pub(crate) async fn before_fill(&self) {
        if self.pause_fill.swap(false, Ordering::Relaxed) {
            yield_now().await;
        }
    }

    /// The flag that fails every publish while set: `put`, `put_batch`, and
    /// `commit_batch` return an engine error without a fjall write.
    #[must_use]
    pub(crate) fn fail_puts(&self) -> Arc<AtomicBool> {
        self.puts.clone()
    }

    /// The countdown of delete calls to fail. `delete_batch` and
    /// `delete_section` each consume one charge, then deletes heal.
    #[must_use]
    pub(crate) fn fail_deletes(&self) -> Arc<AtomicU64> {
        self.deletes.clone()
    }

    /// Drive a write until its first delete waits for a retry.
    pub(crate) async fn pause_at_delete(&self, mut write: Pin<&mut impl Future>) {
        self.deletes.store(1, Ordering::Relaxed);
        poll_fn(|cx| {
            assert!(write.as_mut().poll(cx).is_pending());
            if self.deletes.load(Ordering::Relaxed) == 0 {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await;
    }

    /// The flag that fails point and batch probes while set.
    #[must_use]
    pub(crate) fn fail_reads(&self) -> Arc<AtomicBool> {
        self.reads.clone()
    }

    /// The number of blocking hops that batch probes launched. One batch
    /// probe launches one hop, however many keys it carries.
    #[must_use]
    pub(crate) fn probe_hops(&self) -> u64 {
        self.probes.load(Ordering::Relaxed)
    }

    /// Fails a publish while the put fault is set.
    pub(super) fn put(&self) -> Result<(), FjallCellCacheError> {
        injected(self.puts.load(Ordering::Relaxed))
    }

    /// Fails a probe while the read fault is set.
    pub(super) fn read(&self) -> Result<(), FjallCellCacheError> {
        injected(self.reads.load(Ordering::Relaxed))
    }

    /// Counts one blocking probe hop and fails it while the read fault is set.
    pub(super) fn probe(&self) -> Result<(), FjallCellCacheError> {
        self.probes.fetch_add(1, Ordering::Relaxed);
        self.read()
    }

    /// Consumes one delete charge and fails while charges remain.
    pub(super) fn delete(&self) -> Result<(), FjallCellCacheError> {
        injected(
            self.deletes
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_sub(1))
                .is_ok(),
        )
    }
}

/// Returns the injected error when `fail` is set.
fn injected(fail: bool) -> Result<(), FjallCellCacheError> {
    if fail {
        Err(FjallCellCacheError::Injected)
    } else {
        Ok(())
    }
}
