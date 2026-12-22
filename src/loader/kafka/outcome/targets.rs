//! The saved outputs of a decision, grouped by destination partition.

use super::{At, OutcomeError, Reason};
use crate::decision::{BatchId, Decision, InvalidDecision, Output, RecordFingerprint, SegmentKey};
use crate::timers::datetime::CompactDateTime;
use crate::{Partition, Topic};

/// One saved output at its slot: its index in the outputs of the decision,
/// in run order and then call order.
#[derive(Clone, Copy, Debug)]
pub(super) struct Target {
    /// The slot of the output.
    pub(super) slot: usize,
    /// The coordinates of the output.
    pub(super) at: At,
    /// The fingerprint of the identity of the record.
    pub(super) record: RecordFingerprint,
}

/// The outputs of a batch on one destination partition.
#[derive(Debug)]
pub(super) struct PartitionTargets {
    /// The topic of the partition.
    pub(super) topic: Topic,
    /// The partition.
    pub(super) partition: Partition,
    /// The outputs on the partition, in offset order. It is not empty.
    pub(super) targets: Vec<Target>,
    /// The output with the lowest saved offset.
    pub(super) first: At,
    /// The output with the highest saved offset.
    pub(super) last: At,
}

/// The outputs of a decision that has at least one output, grouped by
/// destination partition.
///
/// A proof reads each partition once, from its lowest saved offset. It
/// restores the original slots from [`Target::slot`].
#[derive(Debug)]
pub(crate) struct Targets {
    segment: SegmentKey,
    batch: BatchId,
    deadline: CompactDateTime,
    /// The coordinates of the first output.
    first: At,
    partitions: Vec<PartitionTargets>,
    slots: usize,
}

impl Targets {
    /// Each output slot must name a distinct Kafka record. Otherwise
    /// recovery could resend one aborted record twice.
    pub(crate) fn new(segment: SegmentKey, decision: &Decision) -> Result<Self, InvalidDecision> {
        let mut outputs: Vec<_> = decision
            .runs()
            .iter()
            .flat_map(|run| &run.outputs)
            .enumerate()
            .collect();
        let slots = outputs.len();

        let first = at(outputs.first().ok_or(InvalidDecision::Outputs)?.1);

        outputs.sort_by(|(_, a), (_, b)| {
            (a.destination.name.as_ref(), a.partition, a.offset).cmp(&(
                b.destination.name.as_ref(),
                b.partition,
                b.offset,
            ))
        });
        if outputs
            .windows(2)
            .any(|pair| at(pair[0].1) == at(pair[1].1))
        {
            return Err(InvalidDecision::RepeatedOffset);
        }
        let partitions: Vec<_> = outputs
            .chunk_by(|(_, a), (_, b)| {
                a.destination.name == b.destination.name && a.partition == b.partition
            })
            .filter_map(|group| {
                let (_, lowest) = group.first()?;
                let (_, highest) = group.last()?;
                Some(PartitionTargets {
                    topic: lowest.destination.name,
                    partition: lowest.partition,
                    first: at(lowest),
                    last: at(highest),
                    targets: group
                        .iter()
                        .map(|&(slot, output)| Target {
                            slot,
                            at: at(output),
                            record: output.record,
                        })
                        .collect(),
                })
            })
            .collect();

        Ok(Self {
            segment,
            batch: decision.batch(),
            deadline: decision.deadline(),
            first,
            partitions,
            slots,
        })
    }

    /// The outputs by destination partition.
    pub(super) fn partitions(&self) -> &[PartitionTargets] {
        &self.partitions
    }

    /// The count of outputs.
    pub(super) fn slots(&self) -> usize {
        self.slots
    }

    /// The coordinates and the record fingerprint of each output, in slot
    /// order, for a test prover.
    #[cfg(test)]
    pub(crate) fn outputs(&self) -> Vec<(At, RecordFingerprint)> {
        let mut outputs: Vec<_> = (self.partitions.iter())
            .flat_map(|partition| &partition.targets)
            .map(|target| (target.slot, target.at, target.record))
            .collect();
        outputs.sort_unstable_by_key(|&(slot, ..)| slot);
        outputs
            .into_iter()
            .map(|(_, at, record)| (at, record))
            .collect()
    }

    /// The error that stops the proof for `reason` at `at`.
    pub(crate) fn stop(&self, reason: Reason, at: At) -> OutcomeError {
        OutcomeError::Stopped {
            segment: self.segment,
            batch: self.batch,
            reason,
            at,
        }
    }

    /// The error for records that pass `max_bytes` at `at`.
    pub(super) fn oversized(&self, at: At, max_bytes: usize) -> OutcomeError {
        OutcomeError::Oversized {
            segment: self.segment,
            batch: self.batch,
            at,
            max_bytes,
        }
    }

    /// Checks that the recovery deadline has not passed.
    ///
    /// # Errors
    ///
    /// Returns [`Reason::Expired`], or an error when the clock is invalid.
    pub(super) fn check(&self) -> Result<(), OutcomeError> {
        if CompactDateTime::now()? >= self.deadline {
            return Err(self.stop(Reason::Expired, self.first));
        }
        Ok(())
    }
}

/// The coordinates of `output`.
fn at(output: &Output) -> At {
    At {
        topic: output.destination.name,
        partition: output.partition,
        offset: output.offset,
    }
}
