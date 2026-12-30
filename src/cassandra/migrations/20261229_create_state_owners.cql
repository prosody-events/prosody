-- Each assignment renews its route until revocation.
CREATE TABLE {{KEYSPACE}}.state_owners (
    segment uuid PRIMARY KEY,
    address text,
    assignment uuid
) WITH default_time_to_live = 60;
