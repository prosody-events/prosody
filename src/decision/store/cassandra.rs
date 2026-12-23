//! The Cassandra decision store.
//!
//! Segment rows live in their own table, so the deduplication table keeps
//! only message ids that expire. The store reads Cassandra directly, with no
//! cache. Each statement uses the session consistency, `LOCAL_QUORUM`, and
//! the driver stamps each write. A write binds a blob, never `NULL`, so it
//! clears a decision without a delete. Each write renews the base TTL.
//!
//! The timestamp generator is per session, so the writes of two successive
//! owners order by their wall clocks. Keyed state makes the same assumption
//! about clock skew: see [`crate::state`].

use super::{DecisionStore, Stored};
use crate::cassandra::errors::CassandraStoreError;
use crate::cassandra::{CassandraStore, TABLE_PENDING_SENDS};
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
        /// Reads the recovery data of a row.
        read: (
            "SELECT recovery_data FROM $keyspace.{} WHERE segment_id = ?",
            TABLE_PENDING_SENDS
        ),
        /// Writes the recovery data of a row with the Cassandra retention period.
        write: (
            "INSERT INTO $keyspace.{} (segment_id, recovery_data) VALUES (?, ?) USING TTL ?",
            TABLE_PENDING_SENDS
        ),
    }
}

/// Segment rows in the `pending_sends` table.
#[derive(Clone, Debug)]
pub(crate) struct CassandraDecisionStore {
    store: CassandraStore,
    queries: Arc<DecisionQueries>,
}

impl CassandraDecisionStore {
    /// A store over the `pending_sends` table of `keyspace`.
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

    async fn read(&self, key: SegmentKey) -> Result<Stored, Self::Error> {
        let result = self
            .store
            .session()
            .execute_unpaged(&self.queries.read, (key,))
            .await?;
        let row = result
            .into_rows_result()?
            .maybe_first_row::<(Option<Bytes>,)>()?;
        Ok(match row {
            None => Stored::Missing,
            Some((None,)) => Stored::Null,
            Some((Some(bytes),)) => Stored::Value(bytes),
        })
    }

    async fn write(&self, key: SegmentKey, pending: Bytes) -> Result<(), Self::Error> {
        self.store
            .session()
            .execute_unpaged(
                &self.queries.write,
                (key, pending.as_ref(), i32::from(self.store.base_ttl())),
            )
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
