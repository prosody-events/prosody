CREATE TABLE {{KEYSPACE}}.pending_sends (segment_id uuid PRIMARY KEY, recovery_data blob);
