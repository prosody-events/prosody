-- Migration: create_pending_sends
-- Timestamp: 20261220
-- Purpose: Hold the recovery data of transactional batches.
--
--          A source partition that sends transactionally has one row, keyed
--          by its UUIDv5 segment id. `recovery_data` holds the encoded batch
--          decision that Prosody must finish after an interruption, or empty
--          bytes when the segment is idle. It holds no message payloads.
--
--          A row has no TTL, even when idle. Each write binds a blob, never
--          NULL, so it overwrites in place and writes no tombstone. Prosody
--          never deletes a row.
--
--          The deduplication table stays unchanged. It holds only message ids
--          that expire, so Cassandra can drop its expired SSTables whole.
--
--          Compatibility with older releases: additive. Older releases never
--          read or write this table.

CREATE TABLE IF NOT EXISTS {{KEYSPACE}}.{{TABLE_PENDING_SENDS}} (
    segment_id    uuid PRIMARY KEY,
    recovery_data blob
) WITH compaction = { 'class': 'UnifiedCompactionStrategy' };
