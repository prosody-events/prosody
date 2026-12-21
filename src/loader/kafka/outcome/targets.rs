//! The saved outputs of a decision, grouped by destination partition.

use super::{At, OutcomeError, Reason, TopicIds};
use crate::decision::{BatchId, Decision, Destination, Output, RecordFingerprint, SegmentKey};
use crate::timers::datetime::CompactDateTime;
use crate::{Partition, Topic};
use futures::future::try_join_all;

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
    /// Each distinct destination, with the coordinates of its first output.
    destinations: Vec<(Destination, At)>,
    partitions: Vec<PartitionTargets>,
    slots: usize,
}

impl Targets {
    /// The outputs of `decision` of the segment `segment`, or `None` when it
    /// has no output. A batch without outputs has no Kafka transaction.
    pub(crate) fn new(segment: SegmentKey, decision: &Decision) -> Option<Self> {
        let mut outputs: Vec<_> = decision
            .runs()
            .iter()
            .flat_map(|run| &run.outputs)
            .enumerate()
            .collect();
        let slots = outputs.len();

        let mut destinations: Vec<(Destination, At)> = Vec::new();
        for (_, output) in &outputs {
            if destinations
                .iter()
                .all(|(destination, _)| destination.name != output.destination.name)
            {
                destinations.push((output.destination, at(output)));
            }
        }
        let &(_, first) = destinations.first()?;

        outputs.sort_by(|(_, a), (_, b)| {
            (a.destination.name.as_ref(), a.partition, a.offset).cmp(&(
                b.destination.name.as_ref(),
                b.partition,
                b.offset,
            ))
        });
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

        Some(Self {
            segment,
            batch: decision.batch(),
            deadline: decision.deadline(),
            first,
            destinations,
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

    /// The error that stops the proof for `reason` at `at`.
    pub(super) fn stop(&self, reason: Reason, at: At) -> OutcomeError {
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

    /// Checks that the recovery deadline has not passed and that each
    /// destination keeps its Kafka id.
    ///
    /// # Errors
    ///
    /// Returns [`Reason::Expired`] or [`Reason::TopicChanged`], or the error
    /// of an id lookup.
    pub(super) async fn check<I: TopicIds>(&self, ids: &I) -> Result<(), OutcomeError> {
        if CompactDateTime::now()? >= self.deadline {
            return Err(self.stop(Reason::Expired, self.first));
        }

        let current = try_join_all(
            self.destinations
                .iter()
                .map(|(destination, _)| ids.current(destination.name)),
        )
        .await?;
        for ((destination, at), id) in self.destinations.iter().zip(current) {
            if id != Some(destination.id) {
                return Err(self.stop(Reason::TopicChanged, *at));
            }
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
