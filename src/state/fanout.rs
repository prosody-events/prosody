//! How a keyed-state read runs its per-cell futures. Each cell type selects
//! its [`Fanout`] at compile time.

use super::STATE_FANOUT_CONCURRENCY;
use futures::stream::{Stream, StreamExt};
use std::convert::identity;
use std::future::Future;
use std::sync::Arc;
use tokio::sync::Semaphore;
use tokio::task::coop::cooperative;

/// The collection work of all keys of a transactional partition shares
/// one limit. Stage and checkout can overlap, so the limit must apply
/// before the coordinator knows the members of a batch.
///
/// Ordinary partitions use only the existing limit within each key.
#[derive(Clone, Default)]
pub struct CollectionBudget(Option<Arc<Semaphore>>);

impl CollectionBudget {
    /// One limit for a partition or a recovery batch.
    pub(crate) fn shared() -> Self {
        Self(Some(Arc::new(Semaphore::new(STATE_FANOUT_CONCURRENCY))))
    }

    /// Runs one collection operation. The permit ends before the caller
    /// waits for any other collection, lease or retry.
    pub(crate) async fn run<F: Future>(&self, operation: F) -> F::Output {
        let _permit = match &self.0 {
            Some(limit) => {
                let permit = limit.acquire().await;
                assert!(permit.is_ok(), "the private collection budget never closes");
                Some(permit)
            }
            None => None,
        };
        cooperative(operation).await
    }
}

/// Runs a stream of per-cell futures and yields their outputs in input order.
pub trait Fanout {
    /// Drives `futures` in input order. `window` bounds the futures in flight.
    fn drive<F: Future<Output: Send> + Send>(
        futures: impl Stream<Item = F> + Send,
        window: usize,
    ) -> impl Stream<Item = F::Output> + Send;
}

/// Polls one future at a time. The stream holds the future inline, so the
/// drive allocates nothing. Use it only for futures that never wait on I/O.
pub enum Sequential {}

/// Overlaps up to `window` futures through
/// [`buffered`](StreamExt::buffered). Each future in flight costs one task
/// allocation.
pub enum Concurrent {}

impl Fanout for Sequential {
    fn drive<F: Future<Output: Send> + Send>(
        futures: impl Stream<Item = F> + Send,
        _window: usize,
    ) -> impl Stream<Item = F::Output> + Send {
        futures.then(identity)
    }
}

impl Fanout for Concurrent {
    fn drive<F: Future<Output: Send> + Send>(
        futures: impl Stream<Item = F> + Send,
        window: usize,
    ) -> impl Stream<Item = F::Output> + Send {
        futures.buffered(window)
    }
}
