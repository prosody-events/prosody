CREATE TABLE {{KEYSPACE}}.query_owners (
    subsystem text, topic text, partition_id int,
    partition_count int, peer_id uuid, assignment uuid,
    PRIMARY KEY ((subsystem, topic), partition_id)
);
