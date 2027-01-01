//! Queries can populate fjall only if no write overlaps their read.
//! A collision costs one fill. No lock spans a read, a handler or an await.

use crate::state::CollectionId;
use ahash::RandomState;
use std::array;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock};
use tokio::sync::Mutex;

#[derive(Default)]
struct Stripe {
    gate: Mutex<()>,
    version: AtomicU64,
    writers: AtomicUsize,
}

#[derive(Default, Clone)]
pub(crate) struct Stripes(Option<Arc<[Stripe; 256]>>);

pub(crate) struct Fill {
    stripes: Arc<[Stripe; 256]>,
    index: usize,
    version: u64,
}

pub(crate) struct Write<'a> {
    writers: &'a AtomicUsize,
    pub(crate) version: u64,
}

impl Stripes {
    pub(crate) fn enabled() -> Self {
        Self(Some(Arc::new(array::from_fn(|_| Stripe::default()))))
    }

    /// A hit requires only a version read. A miss rechecks it before a fill.
    pub(crate) fn version(&self, id: &CollectionId) -> Option<u64> {
        Some(self.0.as_ref()?[index(id)].version.load(Ordering::Acquire))
    }

    pub(crate) async fn write(&self, id: &CollectionId) -> Option<Write<'_>> {
        let stripe = &self.0.as_ref()?[index(id)];
        let _gate = stripe.gate.lock().await;
        stripe.writers.fetch_add(1, Ordering::Relaxed);
        let version = stripe.version.fetch_add(1, Ordering::Release);
        Some(Write {
            writers: &stripe.writers,
            version,
        })
    }

    pub(crate) fn probe(&self, id: &CollectionId) -> Option<Fill> {
        let index = index(id);
        let stripes = self.0.as_ref()?;
        let stripe = &stripes[index];
        let version = stripe.version.load(Ordering::Acquire);
        (stripe.writers.load(Ordering::Acquire) == 0).then(|| Fill {
            stripes: stripes.clone(),
            index,
            version,
        })
    }
}

impl Drop for Write<'_> {
    fn drop(&mut self) {
        self.writers.fetch_sub(1, Ordering::Release);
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
        stripe.version.fetch_add(1, Ordering::Release);
        Ok(())
    }
}

fn index(id: &CollectionId) -> usize {
    static HASHER: LazyLock<RandomState> = LazyLock::new(RandomState::new);
    usize::from(HASHER.hash_one(id).to_le_bytes()[0])
}
