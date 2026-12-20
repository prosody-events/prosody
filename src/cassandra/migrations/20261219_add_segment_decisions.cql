-- Migration: add_segment_decisions
-- Timestamp: 20261219
-- Purpose: Add the column that holds the batch decision of a source segment.
--
-- `pending` on the deduplication table: a partition that sends
-- transactionally has one segment row, keyed by its UUIDv5 segment id. Its
-- `pending` column holds the encoded batch decision, or an empty blob when
-- the partition is idle. A segment row has no TTL. Each write binds a blob,
-- never NULL, so it overwrites in place and writes no tombstone. The table
-- therefore still has no deletes, and its short gc_grace_seconds stays safe.
--
-- Message rows keep their UUIDv8 dedup ids, their TTL, and their cache.
-- They never set `pending`, so it reads as NULL for them. A UUIDv5 key never
-- equals a UUIDv8 key, so the two kinds of rows never share a row.
--
-- Compatibility with older releases:
--   Additive. Older releases select and insert the `id` column by name, so
--   they never read or write the new column.

ALTER TABLE {{KEYSPACE}}.{{TABLE_DEDUPLICATION}} ADD pending blob;
