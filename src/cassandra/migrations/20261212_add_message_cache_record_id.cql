-- Migration: add_message_cache_record_id
-- Timestamp: 20261212
-- Purpose: Add the `record_id` text to the message cache table. It holds the
--          value of the record's `record-id` header. The dedup filter derives
--          the dedup id of a record from that header first, so a record that
--          a load reads from the cache must keep it.
--
-- A write stores an empty string when the record has no header. A NULL value
-- is a row of a release without the column, so a load reads it from Kafka.
--
-- Compatibility with older releases:
--   Additive. Older releases select columns by name, so they never read it.

ALTER TABLE {{KEYSPACE}}.{{TABLE_MESSAGE_CACHE}} ADD record_id text;
