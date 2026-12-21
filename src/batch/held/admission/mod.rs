//! The admission rule of transactional batches: whether the held sends of a
//! run join the open batch of its source partition.
//!
//! Live and deferred messages, timers, and context commits use this one rule.
//! It checks the run alone first, and then the combination with the batch.
//! The rule never splits the outputs of a call, so one call gets one decision
//! and one Kafka transaction.

#[cfg(test)]
mod tests;

use crate::Topic;
use crate::decision::limits::{Budget, DESTINATIONS, Limits, TRANSACTION};
use smallvec::SmallVec;

/// The checked size of held sends: their records and bytes, and their
/// distinct destination topics.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Size {
    budget: Budget,
    topics: SmallVec<[Topic; 4]>,
}

/// What admission does with a run, before its first send.
#[must_use]
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Admission {
    /// The run cannot fit alone. Reject it before the decision. A retry of
    /// the same size gets the same result.
    Reject,
    /// The run fits alone but exceeds a target. Finish the earlier batch
    /// first. Then run this one alone, and close its batch to further joins.
    Alone(Admitted),
    /// Only the combination exceeds a target. Finish the current batch, and
    /// leave the run queued.
    Queue,
    /// The complete run joins the batch.
    Join(Admitted),
}

/// A run that admission accepted, with its checked size. Only [`admit`]
/// makes it, so only admitted work can reserve capacity.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Admitted(Size);

impl Size {
    /// The size of this batch with `run`, or `None` when a count overflows.
    fn join(&self, run: &Self) -> Option<Self> {
        let mut topics = self.topics.clone();
        for topic in &run.topics {
            if !topics.contains(topic) {
                topics.push(*topic);
            }
        }
        let budget = Budget {
            records: self.budget.records.checked_add(run.budget.records)?,
            bytes: self.budget.bytes.checked_add(run.budget.bytes)?,
        };
        Some(Self { budget, topics })
    }

    /// Whether the size fits in `limit` and in the destinations of one
    /// transaction.
    fn fits(&self, limit: Budget) -> bool {
        self.budget.records <= limit.records
            && self.budget.bytes <= limit.bytes
            && self.topics.len() <= DESTINATIONS
    }
}

/// Admits `run` into an open batch of size `batch`, under the call limit of
/// `limits` and the grouping target [`TRANSACTION`]. An empty `batch` starts
/// a new batch.
pub(crate) fn admit(limits: Limits, batch: &Size, run: Size) -> Admission {
    if !run.fits(limits.call()) {
        return Admission::Reject;
    }
    if !run.fits(TRANSACTION) {
        return Admission::Alone(Admitted(run));
    }
    match batch.join(&run) {
        Some(joined) if joined.fits(TRANSACTION) => Admission::Join(Admitted(run)),
        _ => Admission::Queue,
    }
}
