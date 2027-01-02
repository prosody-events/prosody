CREATE TABLE IF NOT EXISTS {{KEYSPACE}}.{{TABLE_PARTITION_OWNERS}} (
    subsystem text, topic text, partition_id int, group_id text,
    partition_count int, peer_id uuid, assignment uuid,
    PRIMARY KEY ((subsystem, topic), partition_id, group_id)
);
