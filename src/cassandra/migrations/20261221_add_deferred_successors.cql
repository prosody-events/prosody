-- V5 rows have no successor. V5 retries have no completion.
-- Add each column separately so an interrupted upgrade can resume.
CREATE TYPE IF NOT EXISTS {{KEYSPACE}}.deferred_timer_successor (
    tag int,
    span frozen<map<text, text>>
);

CREATE TYPE IF NOT EXISTS {{KEYSPACE}}.deferred_timer_completion (
    retry_time int,
    retry_tag int,
    original_time int,
    original_tag int,
    stage_id uuid,
    successor frozen<deferred_timer_successor>
);

ALTER TABLE {{KEYSPACE}}.{{TABLE_DEFERRED_TIMERS}}
    ADD IF NOT EXISTS successor frozen<deferred_timer_successor>;

ALTER TABLE {{KEYSPACE}}.{{TABLE_DEFERRED_TIMERS}}
    ADD IF NOT EXISTS applied_stage_id uuid static;

ALTER TYPE {{KEYSPACE}}.deferred_next_timer
    ADD IF NOT EXISTS successor frozen<deferred_timer_successor>;

ALTER TYPE {{KEYSPACE}}.key_timer_state
    ADD IF NOT EXISTS completion frozen<deferred_timer_completion>;
