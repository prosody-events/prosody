//! Fixtures for transactional Kafka sends.
//!
//! A `read_committed` consumer must see a transactional send only after every
//! state promotion of its batch finishes. These fixtures run the real
//! Cassandra cell store and a real Kafka topic. The oracle computes what a
//! correct run leaves, so a fixture compares the real run with it.

mod baseline;
mod fixture;
mod oracle;
mod visibility;
