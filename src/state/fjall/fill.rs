//! Queries can populate fjall only if no write overlaps their read.
//! A collision costs one fill. No lock spans a read, a handler or an await.

use crate::state::CollectionId;
use ahash::RandomState;
use std::array;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock};
use tokio::sync::Mutex;

#[derive(Default)]
struct Stripe {
    version: Mutex<u64>,
    writers: AtomicUsize,
}

#[derive(Default, Clone)]
pub(crate) struct Stripes(Option<Arc<[Stripe; 256]>>);

pub(crate) struct Fill {
    stripes: Arc<[Stripe; 256]>,
    index: usize,
    version: u64,
}

struct Write<'a>(&'a AtomicUsize);

impl Stripes {
    pub(crate) fn enabled() -> Self {
        Self(Some(Arc::new(array::from_fn(|_| Stripe::default()))))
    }

    pub(crate) async fn write(&self, id: &CollectionId) -> Option<impl Drop + '_> {
        let stripe = &self.0.as_ref()?[index(id)];
        let mut version = stripe.version.lock().await;
        *version += 1;
        stripe.writers.fetch_add(1, Ordering::Relaxed);
        Some(Write(&stripe.writers))
    }

    pub(crate) fn probe(&self, id: &CollectionId) -> Option<Fill> {
        let index = index(id);
        let stripes = self.0.as_ref()?;
        let stripe = &stripes[index];
        let Ok(version) = stripe.version.try_lock() else {
            return None;
        };
        (stripe.writers.load(Ordering::Acquire) == 0).then(|| Fill {
            stripes: stripes.clone(),
            index,
            version: *version,
        })
    }
}

impl Drop for Write<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Release);
    }
}

impl Fill {
    /// Check on the blocking thread so cancellation cannot detach a stale
    /// write.
    pub(super) fn publish(&self) -> Option<impl Drop + '_> {
        let Ok(mut version) = self.stripes[self.index].version.try_lock() else {
            return None;
        };
        if *version != self.version {
            return None;
        }
        *version += 1;
        Some(version)
    }
}

fn index(id: &CollectionId) -> usize {
    static HASHER: LazyLock<RandomState> = LazyLock::new(RandomState::new);
    usize::from(HASHER.hash_one(id).to_le_bytes()[0])
}
