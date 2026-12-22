//! The invariants of a [`Decision`].
//!
//! [`Decision::new`] and the decoder check the same invariants with the same
//! functions, so the memory store and the Cassandra store reject the same
//! bytes. A decision that a caller holds always satisfies them. The shape
//! check is the same for every client. The call limit differs by client.

use super::limits::{DESTINATIONS, Limits, RUNS, needed_records};
use super::{Decision, Destination, Stage};
use crate::error::{ClassifyError, ErrorCategory};
use crate::{Offset, Partition};
use thiserror::Error;

/// Checks the shape of `decision`, and then the call limit of `limits`.
pub(super) fn check(decision: &Decision, limits: Limits) -> Result<(), InvalidDecision> {
    let destinations = decision.destinations();
    check_shape(decision, &destinations)?;
    let records = decision.runs.iter().map(|run| run.outputs.len()).sum();
    check_limits(decision.size(&destinations), records, limits)?;
    Ok(())
}

/// Checks the fixed ceilings and the invariants of `decision`, whose distinct
/// destinations are `destinations`. Every release reads a decision of this
/// shape.
pub(super) fn check_shape(
    decision: &Decision,
    destinations: &[Destination],
) -> Result<(), InvalidDecision> {
    check_destinations(destinations.len())?;
    check_runs(decision.runs.len())?;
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
    Ok(())
}

/// Checks that a call limit of `limits` admits a decision of `len` bytes with
/// `records` outputs.
pub(super) fn check_limits(len: usize, records: usize, limits: Limits) -> Result<(), OverLimit> {
    let needed = needed_records(len, records);
    let limit = limits.call().records;
    if needed > limit {
        return Err(OverLimit { needed, limit });
    }
    Ok(())
}

/// Checks the count of distinct destinations.
pub(crate) fn check_destinations(count: usize) -> Result<(), InvalidDecision> {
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

/// A valid decision that needs a larger call limit than the client has.
#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
#[error("a batch decision needs a call limit of {needed} records, more than the limit of {limit}")]
pub(crate) struct OverLimit {
    /// The least call limit, in records, that admits the decision.
    pub(crate) needed: usize,
    /// The call limit of the client, in records.
    pub(crate) limit: usize,
}

/// A decision that exceeds a batch limit or breaks an invariant. A count
/// over a limit is the count that the check found.
#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
pub(crate) enum InvalidDecision {
    /// The decision exceeds the call limit of the client.
    #[error(transparent)]
    Over(#[from] OverLimit),
    /// The distinct destinations exceed [`DESTINATIONS`].
    #[error("a batch sends to {0} topics, more than the limit of {DESTINATIONS}")]
    Destinations(usize),
    /// The runs exceed [`RUNS`].
    #[error("a batch has {0} runs, more than the limit of {RUNS}")]
    Runs(usize),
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
    /// Two output slots name the same record in a Kafka partition.
    #[error("a batch decision repeats an output offset in one partition")]
    RepeatedOffset,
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
}

impl ClassifyError for InvalidDecision {
    /// An invalid decision stays invalid, so a retry cannot fix it.
    fn classify_error(&self) -> ErrorCategory {
        ErrorCategory::Permanent
    }
}
