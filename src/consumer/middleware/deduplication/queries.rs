//! Prepared CQL statements for the deduplication table.

use crate::cassandra::{TABLE_DEDUPLICATION, TABLE_PENDING_SENDS};
use crate::cassandra_queries;

cassandra_queries! {
    /// Prepared statements for deduplication operations.
    ///
    /// Inherits the session default consistency (`LocalQuorum`). The dedup
    /// write is the durability anchor for the post-commit apply hook: once
    /// `insert` returns Ok the framework commits the Kafka offset, so the
    /// write must be observable by any subsequent reader in the local DC.
    pub struct DeduplicationQueries {
        save: ("INSERT INTO $keyspace.{} (segment_id, recovery_data) VALUES (?, ?)", TABLE_PENDING_SENDS),
        pending: ("SELECT recovery_data FROM $keyspace.{} WHERE segment_id = ?", TABLE_PENDING_SENDS),
        /// Check if a deduplication ID exists.
        check_exists: (
            "SELECT id FROM $keyspace.{} WHERE id = ?",
            TABLE_DEDUPLICATION
        ),
        /// Insert a deduplication ID with TTL.
        insert_with_ttl: (
            "INSERT INTO $keyspace.{} (id) VALUES (?) USING TTL ?",
            TABLE_DEDUPLICATION
        ),
    }
}
