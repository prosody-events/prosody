//! Prepared statements for one deferred timer queue.

use crate::cassandra::TABLE_DEFERRED_TIMERS;
use crate::cassandra_queries;
use crate::timers::datetime::CompactDateTime;
use scylla::{DeserializeValue, SerializeValue};
use std::collections::HashMap;

/// The row or completion supplies the time. A missing tag is invalid.
#[derive(Clone, Debug, PartialEq, Eq, DeserializeValue, SerializeValue)]
pub(crate) struct StoredSuccessor {
    pub(crate) tag: i32,
    pub(crate) span: HashMap<String, String>,
}

/// The minimum hint mirrors the whole delivery, including its explicit request.
#[derive(Clone, Debug, PartialEq, Eq, DeserializeValue, SerializeValue)]
pub(super) struct DeferredNextTimer {
    pub time: CompactDateTime,
    pub span: HashMap<String, String>,
    pub tag: Option<i32>,
    pub successor: Option<StoredSuccessor>,
}

cassandra_queries! {
    /// Statements for deferred timers in one keyspace.
    pub struct Queries {
        /// The last signed time bounds the queue. A stamp alone has no time.
        get_next_static: (
            "SELECT next_timer, retry_count, TTL(span), TTL(retry_count), original_time, applied_stage_id, TTL(applied_stage_id) FROM $keyspace.{} WHERE segment_id = ? AND key = ? ORDER BY original_time DESC LIMIT 1",
            TABLE_DEFERRED_TIMERS
        ),

        /// First time in the first half of the unsigned domain.
        probe_min: (
            "SELECT original_time, span, tag, successor, TTL(span) FROM $keyspace.{} WHERE segment_id = ? AND key = ? AND original_time >= 0 LIMIT 1",
            TABLE_DEFERRED_TIMERS
        ),

        /// First time in the second half.
        probe_negative: (
            "SELECT original_time, span, tag, successor, TTL(span) FROM $keyspace.{} WHERE segment_id = ? AND key = ? AND original_time < 0 LIMIT 1",
            TABLE_DEFERRED_TIMERS
        ),

        /// Next time after a nonnegative value.
        probe_next: (
            "SELECT original_time, span, tag, successor, TTL(span) FROM $keyspace.{} WHERE segment_id = ? AND key = ? AND original_time > ? LIMIT 1",
            TABLE_DEFERRED_TIMERS
        ),

        /// Next time after a negative value. Do not wrap to time zero.
        probe_next_negative: (
            "SELECT original_time, span, tag, successor, TTL(span) FROM $keyspace.{} WHERE segment_id = ? AND key = ? AND original_time > ? AND original_time < 0 LIMIT 1",
            TABLE_DEFERRED_TIMERS
        ),

        /// Check a possible duplicate or a delivery behind the head.
        probe_time: (
            "SELECT original_time, span, tag, successor, TTL(span) FROM $keyspace.{} WHERE segment_id = ? AND key = ? AND original_time = ?",
            TABLE_DEFERRED_TIMERS
        ),

        /// Restore a missing hint and persist a missing legacy tag.
        repair_next_timer: (
            "UPDATE $keyspace.{} USING TTL ? SET next_timer = ?, tag = ? WHERE segment_id = ? AND key = ? AND original_time = ?",
            TABLE_DEFERRED_TIMERS
        ),

        /// The row and its hint share one expiry.
        put: (
            "INSERT INTO $keyspace.{} (segment_id, key, original_time, span, tag, successor, retry_count, next_timer) VALUES (?, ?, ?, ?, ?, ?, ?, ?) USING TTL ?",
            TABLE_DEFERRED_TIMERS
        ),

        /// A replacement and the instruction that authorized it can expire at different times.
        put_stamped: (
            "BEGIN UNLOGGED BATCH \
             INSERT INTO $keyspace.{} (segment_id, key, original_time, span, tag, successor, retry_count, next_timer) VALUES (?, ?, ?, ?, ?, ?, ?, ?) USING TTL ?; \
             UPDATE $keyspace.{} USING TTL ? SET applied_stage_id = ? WHERE segment_id = ? AND key = ?; \
             APPLY BATCH",
            TABLE_DEFERRED_TIMERS, TABLE_DEFERRED_TIMERS
        ),

        /// Update the shared retry count.
        update_retry_count: (
            "UPDATE $keyspace.{} USING TTL ? SET retry_count = ? WHERE segment_id = ? AND key = ?",
            TABLE_DEFERRED_TIMERS
        ),

        /// Advance the head and reset the count only when necessary.
        remove: (
            "BEGIN UNLOGGED BATCH \
             DELETE FROM $keyspace.{} WHERE segment_id = ? AND key = ? AND original_time = ?; \
             UPDATE $keyspace.{} USING TTL ? SET next_timer = ?, retry_count = ? WHERE segment_id = ? AND key = ?; \
             UPDATE $keyspace.{} USING TTL ? SET applied_stage_id = ? WHERE segment_id = ? AND key = ?; \
             APPLY BATCH",
            TABLE_DEFERRED_TIMERS, TABLE_DEFERRED_TIMERS, TABLE_DEFERRED_TIMERS
        ),

        /// Protect one time in both halves of the signed domain.
        clear_except: (
            "BEGIN UNLOGGED BATCH \
             DELETE FROM $keyspace.{} WHERE segment_id = ? AND key = ? AND original_time < ?; \
             DELETE FROM $keyspace.{} WHERE segment_id = ? AND key = ? AND original_time > ?; \
             UPDATE $keyspace.{} USING TTL ? SET next_timer = ? WHERE segment_id = ? AND key = ?; \
             APPLY BATCH",
            TABLE_DEFERRED_TIMERS, TABLE_DEFERRED_TIMERS, TABLE_DEFERRED_TIMERS
        ),

        /// Remove a single row behind the head.
        remove_deferred_timer: (
            "DELETE FROM $keyspace.{} WHERE segment_id = ? AND key = ? AND original_time = ?",
            TABLE_DEFERRED_TIMERS
        ),

        /// Remove the partition and its static columns.
        delete_key: (
            "DELETE FROM $keyspace.{} WHERE segment_id = ? AND key = ?",
            TABLE_DEFERRED_TIMERS
        ),

        /// List live times for `scheduled()`.
        get_deferred_times: (
            "SELECT original_time FROM $keyspace.{} WHERE segment_id = ? AND key = ?",
            TABLE_DEFERRED_TIMERS
        ),
    }
}
