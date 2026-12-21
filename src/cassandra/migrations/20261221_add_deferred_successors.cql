-- Each delivery stores its tag, trace, original write time and dedup
-- retention. The assignment identifies the owner that wrote the change.
-- A final change sets cancelling. An explicit commit leaves it null.
CREATE TYPE IF NOT EXISTS {{KEYSPACE}}.deferred_successor (
    delivery frozen<tuple<int, map<text, text>, int, int>>,
    cancelling boolean,
    assignment uuid
);

-- The owner resolves the previous tentative change before the next
-- call. Keep its time here even if an earlier timer takes the head.
-- The waiting hint stores the longest TTL and the latest original time
-- of requests from explicit commits. Later times need no duplicate check.
ALTER TABLE {{KEYSPACE}}.{{TABLE_DEFERRED_TIMERS}} ADD IF NOT EXISTS (
    successor frozen<deferred_successor>,
    pending_change int static,
    waiting frozen<tuple<int, int>> static
);

-- Existing rows have no successor. Exclude earlier writers before the
-- first successor write. Drain all successors before a rollback.
ALTER TYPE {{KEYSPACE}}.deferred_next_timer ADD IF NOT EXISTS successor frozen<deferred_successor>;
