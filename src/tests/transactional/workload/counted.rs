//! A decision store that counts its operations.

use crate::decision::SegmentKey;
use crate::decision::store::{DecisionStore, Stored};
use bytes::Bytes;
use parking_lot::Mutex;
use std::sync::Arc;

/// A decision store over `S` that records each read and each written row.
/// Clones share the record.
#[derive(Clone)]
pub(super) struct Counted<S> {
    store: S,
    log: Arc<Mutex<Log>>,
}

/// The operations of a [`Counted`] store.
#[derive(Clone, Debug, Default)]
pub(super) struct Log {
    /// The count of reads.
    pub(super) reads: usize,
    /// Each written row, in write order. Empty bytes mark an idle row.
    pub(super) writes: Vec<Bytes>,
}

impl<S> Counted<S> {
    /// Counts the operations on `store`.
    pub(super) fn new(store: S) -> Self {
        Self {
            store,
            log: Arc::default(),
        }
    }

    /// The operations so far.
    pub(super) fn log(&self) -> Log {
        self.log.lock().clone()
    }
}

impl Log {
    /// The decisions that the store saved, in write order.
    pub(super) fn decisions(&self) -> impl Iterator<Item = &Bytes> {
        self.writes.iter().filter(|row| !row.is_empty())
    }
}

impl<S: DecisionStore> DecisionStore for Counted<S> {
    type Error = S::Error;

    async fn read(&self, key: SegmentKey) -> Result<Stored, Self::Error> {
        self.log.lock().reads += 1;
        self.store.read(key).await
    }

    async fn write(&self, key: SegmentKey, pending: Bytes) -> Result<(), Self::Error> {
        self.store.write(key, pending.clone()).await?;
        self.log.lock().writes.push(pending);
        Ok(())
    }
}
