//! The admission of a run to the open batch of its source partition.
//!
//! Live and deferred messages, timers, and context commits use this one rule.
//! It checks the run alone first, and then the combination with the batch.
//! The rule never splits the outputs of a call, so one call gets one decision
//! and one Kafka transaction.

use super::{CallLimitError, check_call};
use crate::Topic;
use crate::decision::limits::{Budget, DECISION_BYTES, Limits, TRANSACTION};
use smallvec::SmallVec;

/// The checked size of held sends: their records and bytes, the bytes that
/// they add to a decision, their runs, and their distinct destination topics.
///
/// `decision` counts the destinations of each run, so a destination that two
/// runs share counts twice. The sum of a batch is then an upper bound.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Size {
    pub(super) budget: Budget,
    pub(super) decision: usize,
    pub(super) runs: usize,
    pub(super) topics: SmallVec<[Topic; 4]>,
}

/// What admission does with a run, before its first send.
#[must_use]
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Admission {
    /// The run cannot fit alone. Reject it before the decision. A retry of
    /// the same size gets the same result.
    Reject(CallLimitError),
    /// The run fits alone but exceeds a target. Finish the earlier batch
    /// first. Then run this one alone, and close its batch to further joins.
    Alone(Admitted),
    /// Only the combination exceeds a target. Finish the current batch, and
    /// start the next batch with the run.
    Queue(Admitted),
    /// The complete run joins the batch.
    Join(Admitted),
}

/// A run that admission accepted, with its checked size. Only [`admit`]
/// makes it, so only admitted work can join or start a batch.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Admitted(pub(super) Size);

impl Admitted {
    /// The checked size of the run.
    pub(crate) fn into_size(self) -> Size {
        self.0
    }
}

impl Size {
    /// The size of one run: its records and bytes, the size of its decision
    /// alone, and its distinct destination topics.
    pub(crate) fn run(budget: Budget, decision: usize, topics: SmallVec<[Topic; 4]>) -> Self {
        Self {
            budget,
            decision,
            runs: 1,
            topics,
        }
    }

    /// The size of a batch with no run.
    pub(crate) fn empty() -> Self {
        Self {
            budget: Budget {
                records: 0,
                bytes: 0,
            },
            decision: 0,
            runs: 0,
            topics: SmallVec::new(),
        }
    }

    /// Adds `run`, which [`admit`] let join this batch. Admission checked
    /// this join, so it never overflows. `Join` keeps the size of the run,
    /// not of the joined batch, so one property checks each admitted size.
    pub(crate) fn add(&mut self, run: &Admitted) {
        if let Some(joined) = self.join(&run.0) {
            *self = joined;
        }
    }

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
        Some(Self {
            budget,
            decision: self.decision.checked_add(run.decision)?,
            runs: self.runs.checked_add(run.runs)?,
            topics,
        })
    }

    /// Checks the records, bytes, and topics against `limit` with
    /// [`check_call`].
    fn check(&self, limit: Budget) -> Result<(), CallLimitError> {
        let (records, bytes) = (self.budget.records, self.budget.bytes);
        check_call(limit.into(), records, bytes, self.topics.len())
    }

    /// Whether the size is within every grouping target of one batch.
    fn targeted(&self, limits: Limits) -> bool {
        self.runs <= limits.ready_runs()
            && self.check(TRANSACTION).is_ok()
            && self.decision <= DECISION_BYTES
    }
}

/// Admits `run` into an open batch of size `batch`, under the call limit of
/// `limits` and the grouping targets: [`TRANSACTION`], [`DECISION_BYTES`],
/// and [`Limits::ready_runs`]. An empty `batch` starts a new batch.
///
/// **Precondition:** a run of two or more calls is within the targets. Only
/// a run of one call can exceed one. Admission checks the whole run against
/// the call limit, so it would reject a long run of calls that each fit.
///
/// The decision limit of `limits` is not a rule here. The coordinator aborts
/// a decision over it before the write.
pub(crate) fn admit(limits: Limits, batch: &Size, run: Size) -> Admission {
    if let Err(error) = run.check(limits.call()) {
        return Admission::Reject(error);
    }
    if !run.targeted(limits) {
        return Admission::Alone(Admitted(run));
    }
    match batch.join(&run) {
        Some(joined) if joined.targeted(limits) => Admission::Join(Admitted(run)),
        _ => Admission::Queue(Admitted(run)),
    }
}
