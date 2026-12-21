//! Prepared CQL statement management for Cassandra timer defer storage.

use crate::cassandra::TABLE_DEFERRED_TIMERS;
use crate::cassandra_queries;
use crate::timers::datetime::CompactDateTime;
use crate::timers::duration::CompactDuration;
use scylla::{DeserializeValue, SerializeValue};
use std::collections::HashMap;
use uuid::Uuid;

/// Only a final change sets the cancellation flag. Every request keeps
/// its original tag, trace and dedup window.
#[derive(Clone, Debug, Default, DeserializeValue, SerializeValue)]
pub(super) struct StoredSuccessor {
    pub delivery: Option<(
        i32,
        HashMap<String, String>,
        CompactDateTime,
        CompactDuration,
    )>,
    pub cancelling: Option<bool>,
    pub assignment: Option<Uuid>,
}

/// The `next_timer` hint keeps the time, trace, tag and successor together.
/// Old hints omit the successor.
#[derive(Clone, Debug, DeserializeValue, SerializeValue)]
pub struct DeferredNextTimer {
    /// `original_time` of the minimum live timer row.
    pub time: CompactDateTime,
    /// W3C trace context span map for context reconstruction.
    pub span: HashMap<String, String>,
    /// The tag of the minimum live timer row. See the `tag` field of
    /// [`CachedTimerEntry`](super::CachedTimerEntry).
    pub tag: Option<i32>,
    pub(super) successor: Option<StoredSuccessor>,
}

cassandra_queries! {
    /// Container for all prepared Cassandra CQL statements used by the timer defer store.
    pub struct Queries {
        /// The live tail proves that a timer remains after the hint expires.
        /// The reverse scan skips tombstones at earlier times.
        get_next_static: (
            "SELECT next_timer, retry_count, TTL(next_timer), TTL(retry_count), pending_change, TTL(pending_change), original_time, waiting, TTL(waiting) FROM $keyspace.{} WHERE segment_id = ? AND key = ? ORDER BY original_time DESC LIMIT 1",
            TABLE_DEFERRED_TIMERS
        ),

        /// Successor probe: first clustering row with `original_time > ?`.
        probe_next: (
            "SELECT original_time, span, tag, successor, TTL(span) FROM $keyspace.{} WHERE segment_id = ? AND key = ? AND original_time > ? LIMIT 1",
            TABLE_DEFERRED_TIMERS
        ),

        /// Reads a delivery that is no longer the queue head.
        probe_time: (
            "SELECT original_time, span, tag, successor, TTL(span) FROM $keyspace.{} WHERE segment_id = ? AND key = ? AND original_time = ?",
            TABLE_DEFERRED_TIMERS
        ),

        /// Minimum-row probe for legacy on-read repair: lowest clustering row in the partition.
        probe_min: (
            "SELECT original_time, span, tag, successor, TTL(span) FROM $keyspace.{} WHERE segment_id = ? AND key = ? LIMIT 1",
            TABLE_DEFERRED_TIMERS
        ),

        /// Legacy on-read repair: synthesize `next_timer` from probed min (LWW, no LWT).
        repair_next_timer: (
            "UPDATE $keyspace.{} USING TTL ? SET next_timer = ? WHERE segment_id = ? AND key = ?",
            TABLE_DEFERRED_TIMERS
        ),

        /// A write leaves each unaffected static column unset.
        put: (
            "INSERT INTO $keyspace.{} (segment_id, key, original_time, span, tag, successor, retry_count, next_timer, pending_change) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) USING TTL ?",
            TABLE_DEFERRED_TIMERS
        ),

        /// Set or clear the duplicate check with the row that changes it.
        put_waiting: (
            "BEGIN UNLOGGED BATCH \
             INSERT INTO $keyspace.{} (segment_id, key, original_time, span, tag, successor, retry_count, next_timer, pending_change) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) USING TTL ?; \
             UPDATE $keyspace.{} USING TTL ? SET waiting = ? WHERE segment_id = ? AND key = ?; \
             APPLY BATCH",
            TABLE_DEFERRED_TIMERS, TABLE_DEFERRED_TIMERS
        ),

        /// Only incomplete admission needs to check all committed requests.
        successors: (
            "SELECT successor FROM $keyspace.{} WHERE segment_id = ? AND key = ?",
            TABLE_DEFERRED_TIMERS
        ),

        /// Updates the `retry_count` static column.
        update_retry_count: (
            "UPDATE $keyspace.{} USING TTL ? SET retry_count = ? WHERE segment_id = ? AND key = ?",
            TABLE_DEFERRED_TIMERS
        ),

        /// Advance the head and reset the count only when necessary.
        remove: (
            "BEGIN UNLOGGED BATCH \
             DELETE FROM $keyspace.{} WHERE segment_id = ? AND key = ? AND original_time = ?; \
             UPDATE $keyspace.{} USING TTL ? SET next_timer = ?, retry_count = ?, pending_change = ? WHERE segment_id = ? AND key = ?; \
             UPDATE $keyspace.{} USING TTL ? SET waiting = ? WHERE segment_id = ? AND key = ?; \
             APPLY BATCH",
            TABLE_DEFERRED_TIMERS, TABLE_DEFERRED_TIMERS, TABLE_DEFERRED_TIMERS
        ),

        /// Removes a specific clustering row (primitive, non-min removal).
        remove_deferred_timer: (
            "DELETE FROM $keyspace.{} WHERE segment_id = ? AND key = ? AND original_time = ?",
            TABLE_DEFERRED_TIMERS
        ),

        /// Deletes the entire partition including static columns.
        delete_key: (
            "DELETE FROM $keyspace.{} WHERE segment_id = ? AND key = ?",
            TABLE_DEFERRED_TIMERS
        ),

        /// Full-partition scan of all live timer times (ascending `original_time` order).
        get_deferred_times: (
            "SELECT original_time, pending_change FROM $keyspace.{} WHERE segment_id = ? AND key = ?",
            TABLE_DEFERRED_TIMERS
        ),
    }
}
