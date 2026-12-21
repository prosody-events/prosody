-- Each delivery stores its tag, trace, original write time and dedup
-- retention. A final change sets cancelling. An explicit commit leaves
-- cancelling null.
CREATE TYPE IF NOT EXISTS {{KEYSPACE}}.deferred_successor (
    delivery frozen<tuple<int, map<text, text>, int, int>>,
    cancelling boolean
);

-- The owner resolves the previous tentative change before the next
-- call. Keep its time here even if an earlier timer takes the head.
-- waiting_ttl records the longest TTL of a request from an explicit
-- commit. Its presence tells the owner to check for a duplicate time.
ALTER TABLE {{KEYSPACE}}.{{TABLE_DEFERRED_TIMERS}} ADD IF NOT EXISTS (
    successor frozen<deferred_successor>,
    pending_change int static,
    waiting_ttl int static
);

-- Existing rows have no successor. Exclude earlier writers before the
-- first successor write. Drain all successors before a rollback.
ALTER TYPE {{KEYSPACE}}.deferred_next_timer ADD IF NOT EXISTS successor frozen<deferred_successor>;
