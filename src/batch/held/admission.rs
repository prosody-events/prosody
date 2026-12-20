//! The admission rule of transactional batches: whether the held sends of a
//! run join the open batch of its source partition.
//!
//! Live and deferred messages, timers, and context commits use this one rule.
//! It checks the run alone first, and then the combination with the batch.
//! The rule never splits the outputs of a call, so one call gets one decision
//! and one Kafka transaction.

#[cfg(test)]
mod tests;

use super::Weight;
use crate::Topic;
use crate::decision::limits::DESTINATIONS;
use smallvec::SmallVec;

/// The limits that admission checks. `target` bounds the work that one batch
/// combines. `call` bounds one run that runs alone.
///
/// **Invariant:** `target` fits in `call`, so a larger call limit never
/// raises the target. Only [`Limits::new`] makes it.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Limits {
    target: Weight,
    call: Weight,
}

/// The checked size of held sends: their records and bytes, and their
/// distinct destination topics.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Size {
    weight: Weight,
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

/// A run that admission accepted, with its checked size. Only
/// [`Limits::admit`] makes it, so only admitted work can reserve capacity.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Admitted(Size);

impl Limits {
    /// The limits of a client with `target` and the call limit `call`.
    /// Returns `None` when `target` does not fit in `call`.
    pub(crate) fn new(target: Weight, call: Weight) -> Option<Self> {
        target.fits(call).then_some(Self { target, call })
    }

    /// Admits `run` into an open batch of size `batch`. An empty `batch`
    /// starts a new batch.
    pub(crate) fn admit(&self, batch: &Size, run: Size) -> Admission {
        if !run.fits(self.call) {
            return Admission::Reject;
        }
        if !run.fits(self.target) {
            return Admission::Alone(Admitted(run));
        }
        match batch.join(&run) {
            Some(joined) if joined.fits(self.target) => Admission::Join(Admitted(run)),
            _ => Admission::Queue,
        }
    }
}

impl Size {
    /// The size of this batch with `run`, or `None` when a count overflows.
    fn join(&self, run: &Self) -> Option<Self> {
        let mut topics = self.topics.clone();
        for topic in &run.topics {
            if !topics.contains(topic) {
                topics.push(*topic);
            }
        }
        let weight = Weight {
            records: self.weight.records.checked_add(run.weight.records)?,
            bytes: self.weight.bytes.checked_add(run.weight.bytes)?,
        };
        Some(Self { weight, topics })
    }

    /// Whether the size fits in `limit` and in the destinations of one
    /// transaction.
    fn fits(&self, limit: Weight) -> bool {
        self.weight.fits(limit) && self.topics.len() <= DESTINATIONS
    }
}
