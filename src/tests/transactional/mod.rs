//! Fixtures for transactional Kafka sends.
//!
//! A transactional send must stay hidden until every state promotion of its
//! batch finishes. These fixtures hold each promotion at a gate over the
//! memory cell store. The oracle computes the state that a correct run
//! leaves, so a fixture compares the real run with it.

use crate::decision::limits::{Budget, TRANSACTION};

mod batches;
pub(crate) mod broker;
mod capacity;
mod destinations;
mod dispatch;
mod failures;
mod fixture;
mod handler;
mod large;
mod limit;
mod mixed;
mod oracle;
mod order;
pub(crate) mod probes;
mod publish;
mod restart;
mod retire;
mod visibility;
mod workload;

/// The call limit of the release requirement: 10,000 records and 8 MiB.
const REQUIRED: Budget = Budget {
    records: 10_000,
    bytes: TRANSACTION.bytes,
};
