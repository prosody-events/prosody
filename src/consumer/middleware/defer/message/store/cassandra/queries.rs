//! Prepared CQL statement management for Cassandra defer storage.

#![allow(dead_code, reason = "fields used in implementation")]

use crate::cassandra::TABLE_DEFERRED_OFFSETS;
use crate::cassandra_queries;

cassandra_queries! {
    /// Container for all prepared Cassandra CQL statements used by the defer store.
    pub struct Queries {
        /// Static-column read (`next_offset`, `retry_count`, and their TTLs).
        ///
        /// Selects only static columns. `ORDER BY offset DESC LIMIT 1`
        /// resolves the static row on the live tail of the partition —
        /// FIFO completion leaves a tombstone graveyard at low `offset`,
        /// and a forward `LIMIT 1` walks straight through it. Reverse
        /// scan is the same I/O cost when paired with `LIMIT 1` and
        /// skips the graveyard.
        get_next_static: (
            "SELECT next_offset, retry_count, TTL(next_offset), TTL(retry_count) FROM $keyspace.{} WHERE segment_id = ? AND key = ? ORDER BY offset DESC LIMIT 1",
            TABLE_DEFERRED_OFFSETS
        ),

        /// Successor probe: first clustering row with `offset > ?`.
        probe_next: (
            "SELECT offset FROM $keyspace.{} WHERE segment_id = ? AND key = ? AND offset > ? LIMIT 1",
            TABLE_DEFERRED_OFFSETS
        ),

        /// Offset slice: the live offsets after a live offset, in order. It
        /// starts at a live row, so it crosses no tombstone of a removed
        /// prefix.
        offsets_after: (
            "SELECT offset FROM $keyspace.{} WHERE segment_id = ? AND key = ? AND offset > ? LIMIT ?",
            TABLE_DEFERRED_OFFSETS
        ),

        /// Minimum-row probe for legacy on-read repair: lowest clustering row in the partition.
        probe_min: (
            "SELECT offset FROM $keyspace.{} WHERE segment_id = ? AND key = ? LIMIT 1",
            TABLE_DEFERRED_OFFSETS
        ),

        /// Legacy on-read repair: synthesize `next_offset` from probed min (LWW, no LWT).
        repair_next_offset: (
            "UPDATE $keyspace.{} USING TTL ? SET next_offset = ? WHERE segment_id = ? AND key = ?",
            TABLE_DEFERRED_OFFSETS
        ),

        /// INSERT with `retry_count = 0` and `next_offset = offset` (first deferral).
        insert_deferred_message_with_retry_count: (
            "INSERT INTO $keyspace.{} (segment_id, key, offset, retry_count, next_offset) VALUES (?, ?, ?, ?, ?) USING TTL ?",
            TABLE_DEFERRED_OFFSETS
        ),

        /// INSERT without touching `retry_count` or `next_offset` (monotonic append).
        insert_deferred_message_without_retry_count: (
            "INSERT INTO $keyspace.{} (segment_id, key, offset) VALUES (?, ?, ?) USING TTL ?",
            TABLE_DEFERRED_OFFSETS
        ),

        /// Updates the `retry_count` static column.
        update_retry_count: (
            "UPDATE $keyspace.{} USING TTL ? SET retry_count = ? WHERE segment_id = ? AND key = ?",
            TABLE_DEFERRED_OFFSETS
        ),

        /// UNLOGGED BATCH — `complete_through`: one range delete of the
        /// offsets up to the bound, and the successor as `next_offset` with its
        /// `retry_count`.
        batch_complete_through: (
            "BEGIN UNLOGGED BATCH \
             DELETE FROM $keyspace.{} WHERE segment_id = ? AND key = ? AND offset <= ?; \
             UPDATE $keyspace.{} USING TTL ? SET next_offset = ?, retry_count = ? WHERE segment_id = ? AND key = ?; \
             APPLY BATCH",
            TABLE_DEFERRED_OFFSETS, TABLE_DEFERRED_OFFSETS
        ),

        /// UNLOGGED BATCH — out-of-order append: INSERT + lower `next_offset`.
        batch_append_with_next: (
            "BEGIN UNLOGGED BATCH \
             INSERT INTO $keyspace.{} (segment_id, key, offset) VALUES (?, ?, ?) USING TTL ?; \
             UPDATE $keyspace.{} USING TTL ? SET next_offset = ? WHERE segment_id = ? AND key = ?; \
             APPLY BATCH",
            TABLE_DEFERRED_OFFSETS, TABLE_DEFERRED_OFFSETS
        ),

        /// Deletes the entire partition including static columns.
        delete_key: (
            "DELETE FROM $keyspace.{} WHERE segment_id = ? AND key = ?",
            TABLE_DEFERRED_OFFSETS
        ),
    }
}
