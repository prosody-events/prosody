-- Migration: add_deferred_timer_tag
-- Timestamp: 20261213
-- Purpose: Add the `tag` of the deferred application timer to its row and to
--          the `deferred_next_timer` UDT. A deferred retry derives the
--          identities of its sends from the timer that fired first, and the
--          tag is part of that timer's identity.
--
-- The column is a copy of the tag when the timer was deferred. It is not the
-- live tag of a timer, so it never decides a schedule, a fire, or a commit.
-- A NULL tag is a row of a release without the column. Its retry takes a new
-- random tag, as before.
--
-- Compatibility with older releases:
--   Additive. Older releases select columns by name and ignore the excess
--   UDT field, which they write as NULL.

ALTER TABLE {{KEYSPACE}}.{{TABLE_DEFERRED_TIMERS}} ADD tag int;
ALTER TYPE {{KEYSPACE}}.deferred_next_timer ADD tag int;
