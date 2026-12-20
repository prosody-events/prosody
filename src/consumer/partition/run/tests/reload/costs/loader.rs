//! A memory loader that counts its loads and the permits that its records
//! hold.

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use serde_json::Value;

use crate::consumer::decode::DecodedRecord;
use crate::consumer::message::ConsumerRecord;
use crate::loader::{MemoryLoader, MessageLoader};
use crate::{Offset, Partition, Topic};

/// A [`MemoryLoader`] that counts each load. A loaded record holds its
/// permit until it drops, so the peak of the held permits is the peak of the
/// records that live at once.
#[derive(Clone)]
pub(super) struct Counting {
    pub(super) inner: MemoryLoader<Value>,
    pub(super) counts: Arc<Counts>,
    permits: usize,
}

/// The loads of a [`Counting`] loader.
#[derive(Default)]
pub(super) struct Counts {
    /// Loads that wait for a permit: each head, and each single reload.
    pub(super) waits: AtomicUsize,
    /// Loads that take a permit only when one is free, which started.
    pub(super) tries: AtomicUsize,
    /// Tries that failed: no free permit, or no message.
    pub(super) refused: AtomicUsize,
    /// The most permits that records held at once.
    pub(super) peak: AtomicUsize,
}

impl Counting {
    /// A loader with `permits` permits.
    pub(super) fn new(permits: usize) -> Self {
        Self {
            inner: MemoryLoader::with_capacity(permits),
            counts: Arc::default(),
            permits,
        }
    }

    /// Records the permits that records hold after a load.
    fn sample(&self) {
        let held = self.permits - self.inner.available_permits();
        self.counts.peak.fetch_max(held, Ordering::SeqCst);
    }
}

impl MessageLoader for Counting {
    type Error = <MemoryLoader<Value> as MessageLoader>::Error;
    type Payload = Value;

    fn load_message(
        &self,
        topic: Topic,
        partition: Partition,
        offset: Offset,
    ) -> impl Future<Output = Result<ConsumerRecord<Value>, Self::Error>> + Send {
        async move {
            self.counts.waits.fetch_add(1, Ordering::SeqCst);
            let loaded = self.inner.load_message(topic, partition, offset).await;
            self.sample();
            loaded
        }
    }

    fn try_load_message(
        &self,
        topic: Topic,
        partition: Partition,
        offset: Offset,
    ) -> impl Future<Output = Result<ConsumerRecord<Value>, Self::Error>> + Send {
        async move {
            self.counts.tries.fetch_add(1, Ordering::SeqCst);
            let loaded = self.inner.try_load_message(topic, partition, offset).await;
            match &loaded {
                Ok(_) => self.sample(),
                Err(_) => {
                    self.counts.refused.fetch_add(1, Ordering::SeqCst);
                }
            }
            loaded
        }
    }

    async fn cache_record(&self, record: DecodedRecord<Value>) {
        self.inner.cache_record(record).await;
    }
}
