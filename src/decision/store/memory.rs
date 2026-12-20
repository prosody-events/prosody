//! The in-memory decision store, the oracle of the Cassandra store.

use super::DecisionStore;
use crate::decision::SegmentKey;
use ahash::RandomState;
use bytes::Bytes;
use scc::HashMap;
use std::convert::Infallible;
use std::sync::Arc;

/// Segment rows in memory. Clones share the rows. A row stays until the store
/// drops, and the store holds one row for each segment.
#[derive(Clone, Debug, Default)]
pub(crate) struct MemoryDecisionStore {
    rows: Arc<HashMap<SegmentKey, Bytes, RandomState>>,
}

impl DecisionStore for MemoryDecisionStore {
    type Error = Infallible;

    async fn read(&self, key: SegmentKey) -> Result<Option<Bytes>, Self::Error> {
        Ok(self
            .rows
            .read_async(&key, |_, pending| pending.clone())
            .await)
    }

    async fn write(&self, key: SegmentKey, pending: Bytes) -> Result<(), Self::Error> {
        self.rows.upsert_async(key, pending).await;
        Ok(())
    }
}
