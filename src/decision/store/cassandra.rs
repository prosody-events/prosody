//! The Cassandra decision store.
//!
//! Segment rows share the deduplication table with message rows. The store
//! never uses the message cache. Each statement uses the session consistency,
//! `LOCAL_QUORUM`, and the driver stamps each write. A write binds a blob,
//! never `NULL`, so it writes no tombstone.

use super::DecisionStore;
use crate::cassandra::errors::CassandraStoreError;
use crate::cassandra::{CassandraStore, TABLE_DEDUPLICATION};
use crate::cassandra_queries;
use crate::decision::SegmentKey;
use bytes::Bytes;
use scylla::_macro_internal::{CellWriter, ColumnType, WrittenCellProof};
use scylla::serialize::SerializationError;
use scylla::serialize::value::SerializeValue;
use std::sync::Arc;

cassandra_queries! {
    /// The prepared statements of segment rows.
    pub(crate) struct DecisionQueries {
        /// Reads the pending column of a row.
        read: (
            "SELECT pending FROM $keyspace.{} WHERE id = ?",
            TABLE_DEDUPLICATION
        ),
        /// Writes the pending column of a row with no TTL.
        write: (
            "INSERT INTO $keyspace.{} (id, pending) VALUES (?, ?)",
            TABLE_DEDUPLICATION
        ),
    }
}

/// Segment rows in the deduplication table.
#[derive(Clone, Debug)]
pub(crate) struct CassandraDecisionStore {
    store: CassandraStore,
    queries: Arc<DecisionQueries>,
}

impl CassandraDecisionStore {
    /// A store over the deduplication table of `keyspace`.
    ///
    /// # Errors
    ///
    /// Returns [`CassandraStoreError`] when a statement does not prepare.
    pub(crate) async fn new(
        store: CassandraStore,
        keyspace: &str,
    ) -> Result<Self, CassandraStoreError> {
        let queries = Arc::new(DecisionQueries::new(store.session(), keyspace).await?);
        Ok(Self { store, queries })
    }
}

impl DecisionStore for CassandraDecisionStore {
    type Error = CassandraStoreError;

    async fn read(&self, key: SegmentKey) -> Result<Option<Bytes>, Self::Error> {
        let result = self
            .store
            .session()
            .execute_unpaged(&self.queries.read, (key,))
            .await?;
        let row = result
            .into_rows_result()?
            .maybe_first_row::<(Option<Bytes>,)>()?;
        Ok(row.and_then(|(pending,)| pending))
    }

    async fn write(&self, key: SegmentKey, pending: Bytes) -> Result<(), Self::Error> {
        self.store
            .session()
            .execute_unpaged(&self.queries.write, (key, pending.as_ref()))
            .await?;
        Ok(())
    }
}

impl SerializeValue for SegmentKey {
    fn serialize<'b>(
        &self,
        typ: &ColumnType,
        writer: CellWriter<'b>,
    ) -> Result<WrittenCellProof<'b>, SerializationError> {
        self.0.serialize(typ, writer)
    }
}
