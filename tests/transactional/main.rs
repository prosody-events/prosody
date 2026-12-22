//! End-to-end checks of sends against real Kafka and Cassandra, for
//! transactional sends.
//!
//! - [`baseline`] measures the cost of sends on a pipeline client.
//! - [`output`] reads an output partition and counts its transaction markers.
//! - [`selection`] checks which input topics use transactions.

#![recursion_limit = "512"]

mod baseline;
#[path = "../common/mod.rs"]
mod common;
mod output;
mod selection;
