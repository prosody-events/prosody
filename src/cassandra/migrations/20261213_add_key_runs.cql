-- Migration: add_key_runs
-- Timestamp: 20261213
-- Purpose: Add the columns that key runs and record identities use.
--
-- `run_dedup_ids` on the keyed-state cell table: a key can process several
-- queued messages as one run, which commits in one transaction. The Staged
-- and Committed marker rows of a run store the dedup ids of every message of
-- the run except the first, 16 bytes each, in offset order. The marker
-- payload keeps the id of the first message. Admission records each id of the
-- list. Every marker write binds the column. A single event binds an empty
-- blob, so an overwrite leaves no stale list and writes no tombstone. Readers
-- treat a NULL value as an empty list.
--
-- `record_id` on the message cache table: the value of the record's
-- `record-id` header. The dedup filter derives the dedup id of a record from
-- that header first, so a record that a load reads from the cache must keep
-- it. A write stores an empty string when the record has no header. A NULL
-- value is a row of a release without the column, so a load reads it from
-- Kafka.
--
-- `tag` on the deferred timers table and the `deferred_next_timer` UDT: the
-- tag of the deferred application timer when it was deferred. A deferred
-- retry derives the identities of its sends from the timer that fired first,
-- and the tag is part of that timer's identity. The column is a copy, not the
-- live tag of a timer, so it never decides a schedule, a fire, or a commit.
-- A NULL tag is a row of a release without the column. Its retry takes a new
-- random tag.
--
-- Compatibility with older releases:
--   Additive. Older releases select columns by name, so they never read the
--   new columns, and they ignore the excess UDT field, which they write as
--   NULL. A consumer of this release migrates each partition to timer segment
--   version 5 when it takes the partition, and older releases refuse
--   version 5.

ALTER TABLE {{KEYSPACE}}.{{TABLE_KEYED_STATE_CELL}} ADD run_dedup_ids blob;
ALTER TABLE {{KEYSPACE}}.{{TABLE_MESSAGE_CACHE}} ADD record_id text;
ALTER TABLE {{KEYSPACE}}.{{TABLE_DEFERRED_TIMERS}} ADD tag int;
ALTER TYPE {{KEYSPACE}}.deferred_next_timer ADD tag int;
