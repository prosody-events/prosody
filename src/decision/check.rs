//! The invariants of a [`Decision`].
//!
//! [`Decision::new`] and the decoder check the same invariants with the same
//! functions, so the memory store and the Cassandra store reject the same
//! bytes. A decision that a caller holds always satisfies them.

use super::limits::{DESTINATIONS, Limits, RUNS};
use super::{Decision, Stage};
use crate::error::{ClassifyError, ErrorCategory};
use crate::{Offset, Partition, Topic};
use thiserror::Error;

/// Checks the limits first and then the invariants, in the order that the
/// decoder meets them.
pub(super) fn check(decision: &Decision, limits: Limits) -> Result<(), InvalidDecision> {
    let destinations = decision.destinations();
    check_bytes(decision.size(&destinations), limits)?;
    check_destinations(destinations.len())?;
    check_runs(decision.runs.len())?;
    let mut records = 0;
    for run in &decision.runs {
        records += run.outputs.len();
        check_records(records, limits)?;
    }

    if decision.runs.is_empty() {
        return Err(InvalidDecision::Empty);
    }
    for run in &decision.runs {
        if let Stage::Staged { collections, .. } = &run.stage
            && collections.is_empty()
        {
            return Err(InvalidDecision::Collections);
        }
        if run.outputs.is_empty() {
            return Err(InvalidDecision::Outputs);
        }
        for output in &run.outputs {
            if output.partition.is_negative() || output.offset.is_negative() {
                return Err(InvalidDecision::Coordinate {
                    partition: output.partition,
                    offset: output.offset,
                });
            }
        }
    }

    // The list holds distinct destinations, so a repeated name has another
    // topic id.
    for (index, destination) in destinations.iter().enumerate() {
        if destinations[..index]
            .iter()
            .any(|earlier| earlier.name == destination.name)
        {
            return Err(InvalidDecision::TopicIds(destination.name));
        }
    }
    Ok(())
}

/// Checks the size of an encoding.
pub(super) fn check_bytes(len: usize, limits: Limits) -> Result<(), InvalidDecision> {
    let limit = limits.decision();
    if len > limit {
        return Err(InvalidDecision::Bytes { len, limit });
    }
    Ok(())
}

/// Checks the count of distinct destinations.
pub(super) fn check_destinations(count: usize) -> Result<(), InvalidDecision> {
    if count > DESTINATIONS {
        return Err(InvalidDecision::Destinations(count));
    }
    Ok(())
}

/// Checks the count of runs.
pub(super) fn check_runs(count: usize) -> Result<(), InvalidDecision> {
    if count > RUNS {
        return Err(InvalidDecision::Runs(count));
    }
    Ok(())
}

/// Checks the count of outputs of the runs so far. Both paths check after
/// each run, so they find the same count.
pub(super) fn check_records(count: usize, limits: Limits) -> Result<(), InvalidDecision> {
    let limit = limits.call().records;
    if count > limit {
        return Err(InvalidDecision::Records { count, limit });
    }
    Ok(())
}

/// A decision that exceeds a batch limit or breaks an invariant. A count
/// over a limit is the count that the check found.
#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
pub(crate) enum InvalidDecision {
    /// The encoding exceeds [`Limits::decision`].
    #[error("a batch decision needs {len} bytes, more than the limit of {limit}")]
    Bytes {
        /// The size of the encoding.
        len: usize,
        /// The decision limit.
        limit: usize,
    },
    /// The distinct destinations exceed [`DESTINATIONS`].
    #[error("a batch sends to {0} topics, more than the limit of {DESTINATIONS}")]
    Destinations(usize),
    /// The runs exceed [`RUNS`].
    #[error("a batch has {0} runs, more than the limit of {RUNS}")]
    Runs(usize),
    /// The outputs of the runs up to the first run over the limit exceed the
    /// records of one call.
    #[error("a batch has at least {count} outputs, more than the limit of {limit}")]
    Records {
        /// The outputs of the runs up to the first run over the limit.
        count: usize,
        /// The records of one call.
        limit: usize,
    },
    /// The decision has no runs.
    #[error("a batch decision has no runs")]
    Empty,
    /// A staged run names no collection.
    #[error("a staged run of a batch decision names no collection")]
    Collections,
    /// A run has no outputs, so recovery cannot prove the outcome of its
    /// transaction.
    #[error("a run of a batch decision has no outputs")]
    Outputs,
    /// An output has a negative partition or offset.
    #[error(
        "a batch decision output has partition {partition} and offset {offset}, but neither can \
         be negative"
    )]
    Coordinate {
        /// The partition of the output.
        partition: Partition,
        /// The offset of the output.
        offset: Offset,
    },
    /// Two destinations have the same topic name and different topic ids.
    #[error("topic {0} has more than one topic id in a batch decision")]
    TopicIds(Topic),
}

impl ClassifyError for InvalidDecision {
    /// An invalid decision stays invalid, so a retry cannot fix it.
    fn classify_error(&self) -> ErrorCategory {
        ErrorCategory::Permanent
    }
}
