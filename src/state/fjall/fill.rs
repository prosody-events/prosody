//! Queries can populate fjall only if no write overlaps their read.
//! A collision costs one fill. No lock spans a read, a handler or an await.

use crate::state::CollectionId;
use ahash::RandomState;
use std::array;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock};
use tokio::sync::Mutex;

#[derive(Default)]
struct Stripe {
    gate: Mutex<()>,
    version: AtomicU64,
    writers: AtomicUsize,
    query_fills: AtomicU64,
    uncertain: AtomicBool,
}

#[derive(Default, Clone)]
pub(crate) struct Stripes(Option<Arc<[Stripe; 256]>>);

pub(crate) struct Fill {
    stripes: Arc<[Stripe; 256]>,
    index: usize,
    version: u64,
}

pub(crate) struct Write<'a> {
    stripe: &'a Stripe,
    pending: bool,
}

impl Stripes {
    pub(crate) fn enabled() -> Self {
        Self(Some(Arc::new(array::from_fn(|_| Stripe::default()))))
    }

    /// Only a query can publish another projection for this key during
    /// an ingestion read. Writes to unrelated keys must not suppress that fill.
    pub(crate) fn query_fills(&self, id: &CollectionId) -> Option<u64> {
        Some(
            self.0.as_ref()?[index(id)]
                .query_fills
                .load(Ordering::Acquire),
        )
    }

    pub(crate) async fn write(&self, id: &CollectionId) -> Option<Write<'_>> {
        let stripe = &self.0.as_ref()?[index(id)];
        let _gate = stripe.gate.lock().await;
        stripe.writers.fetch_add(1, Ordering::Relaxed);
        stripe.version.fetch_add(1, Ordering::Release);
        Some(Write {
            stripe,
            pending: false,
        })
    }

    /// A query must bypass the cache after an uncertain direct write.
    /// Ingestion still owns its key and can fill the cache as usual.
    pub(crate) fn uncertain(&self, id: &CollectionId) -> bool {
        self.0
            .as_ref()
            .is_some_and(|stripes| stripes[index(id)].uncertain.load(Ordering::Acquire))
    }

    pub(crate) fn probe(&self, id: &CollectionId) -> Option<Fill> {
        let index = index(id);
        let stripes = self.0.as_ref()?;
        let stripe = &stripes[index];
        let version = stripe.version.load(Ordering::Acquire);
        (stripe.writers.load(Ordering::Acquire) == 0 && !stripe.uncertain.load(Ordering::Acquire))
            .then(|| Fill {
                stripes: stripes.clone(),
                index,
                version,
            })
    }
}

impl Write<'_> {
    pub(crate) fn can_fill(&self, before: Option<u64>) -> bool {
        Some(self.stripe.query_fills.load(Ordering::Acquire)) == before
    }

    /// A cancelled or failed direct write can still reach Cassandra.
    /// An unrelated write cannot resolve that uncertainty. Stop query fills on
    /// this stripe until the next assignment.
    pub(crate) async fn confirm<T, E>(
        &mut self,
        write: impl Future<Output = Result<T, E>>,
    ) -> Result<T, E> {
        self.pending = true;
        let result = write.await?;
        self.pending = false;
        Ok(result)
    }
}

impl Drop for Write<'_> {
    fn drop(&mut self) {
        if self.pending {
            self.stripe.uncertain.store(true, Ordering::Release);
        }
        self.stripe.writers.fetch_sub(1, Ordering::Release);
    }
}

impl Fill {
    /// Check on the blocking thread so cancellation cannot detach a stale
    /// write.
    pub(super) fn publish(&self, batch: fjall::OwnedWriteBatch) -> fjall::Result<()> {
        let stripe = &self.stripes[self.index];
        let Ok(_gate) = stripe.gate.try_lock() else {
            return Ok(());
        };
        if stripe.version.load(Ordering::Relaxed) != self.version {
            return Ok(());
        }
        batch.commit()?;
        stripe.query_fills.fetch_add(1, Ordering::Release);
        stripe.version.fetch_add(1, Ordering::Release);
        Ok(())
    }
}

fn index(id: &CollectionId) -> usize {
    static HASHER: LazyLock<RandomState> = LazyLock::new(RandomState::new);
    usize::from(HASHER.hash_one(id).to_le_bytes()[0])
}
