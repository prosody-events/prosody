//! The decision store that belongs to each trigger store.

use super::StoreCreationError;
use crate::decision::store::{CassandraDecisionStore, DecisionStore, MemoryDecisionStore};
use crate::timers::store::TriggerStoreProvider;
use crate::timers::store::cassandra::CassandraTriggerStoreProvider;
use crate::timers::store::memory::InMemoryTriggerStoreProvider;
use std::future::ready;

/// A trigger store provider, with the store of the decision rows of its
/// segments. A consumer takes its decision store only from its trigger store
/// provider.
///
/// **Invariant:** the segment version and the segment row live in one store,
/// with one lifetime. Recovery raises a segment to V6 only after its row
/// exists, so V6 states that the row exists. A row in another store breaks
/// that statement, and the next owner of the partition stops on a missing
/// row.
pub(crate) trait SegmentRows: TriggerStoreProvider {
    /// The store of the decision rows.
    type Rows: DecisionStore + Clone;

    /// The decision store of the segments of this provider.
    ///
    /// # Errors
    ///
    /// Returns [`StoreCreationError`] when the store cannot start.
    fn rows(&self) -> impl Future<Output = Result<Self::Rows, StoreCreationError>> + Send;
}

/// Each clone of the provider shares its rows, as it shares its segments.
impl SegmentRows for InMemoryTriggerStoreProvider {
    type Rows = MemoryDecisionStore;

    fn rows(&self) -> impl Future<Output = Result<Self::Rows, StoreCreationError>> + Send {
        ready(Ok(self.decisions().clone()))
    }
}

/// The rows live in the keyspace of the segments.
impl SegmentRows for CassandraTriggerStoreProvider {
    type Rows = CassandraDecisionStore;

    async fn rows(&self) -> Result<Self::Rows, StoreCreationError> {
        let store = self.store();
        Ok(CassandraDecisionStore::new(store.clone(), store.keyspace()).await?)
    }
}
