-- Migration: add_keyed_state_run_dedup
-- Timestamp: 20261205
-- Purpose: Add the `run_dedup_ids` blob to the keyed-state cell table. A key can
--          process several queued messages as one run, which commits in one
--          transaction. The Staged and Committed marker rows of a run store
--          the dedup ids of every message of the run except the first, 16
--          bytes each, in offset order. The marker payload keeps the id of
--          the first message. Admission records each id of the list.
--
-- Every marker write binds the column. A single event binds an empty blob, so
-- an overwrite leaves no stale list and writes no tombstone. A NULL value is a
-- row of a release without runs, and readers treat it as an empty list.
--
-- Compatibility with older releases:
--   Additive. Older releases select columns by name, so they never read it.
--   A consumer of this release migrates each partition to timer segment
--   version 5 when it takes the partition, and older releases refuse version 5.

ALTER TABLE {{KEYSPACE}}.{{TABLE_KEYED_STATE_CELL}} ADD run_dedup_ids blob;
