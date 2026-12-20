//! The batch decision of a source segment.
//!
//! A transactional batch publishes the sends of one or more key runs of one
//! source partition in one Kafka transaction. Before the first promotion, the
//! owner of the partition saves one [`Decision`] in the segment row of the
//! deduplication table. After that write, the owner must finish the batch. It
//! promotes each staged collection, publishes each output, and retires each
//! source. A new owner reads the decision to recover the batch.
//!
//! A decision holds identities, coordinates, and fingerprints. It never holds
//! a payload or a cell value. The `codec` module owns its frozen wire format.

use crate::record::RecordId;
use crate::segment::partition_segment_id;
use crate::state::marker::StageId;
use crate::state::session::sealed::{MessageMarker, Reload};
use crate::state::{StateName, StateType, TimerEventRef};
use crate::timers::datetime::CompactDateTime;
use crate::{Key, Offset, Partition, Topic};
use std::sync::Arc;
use uuid::Uuid;
use xxhash_rust::xxh3::xxh3_128;

mod check;
mod codec;
pub(crate) mod limits;
pub(crate) mod store;
#[cfg(test)]
mod tests;

pub(crate) use check::InvalidDecision;
pub(crate) use codec::DecodeError;

/// The key of the segment row of a source partition in the deduplication
/// table.
///
/// It is the `UUIDv5` [`partition_segment_id`] of the partition. A message row
/// uses a `UUIDv8` dedup id, so a segment row and a message row never share a
/// key.
#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
pub(crate) struct SegmentKey(Uuid);

/// The identity of one transactional batch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct BatchId(Uuid);

/// The Kafka id of a topic. A topic that Kafka deletes and creates again gets
/// a new id under the same name.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct TopicId(Uuid);

/// The 128-bit XXH3 hash of the text of a [`RecordId`]. Recovery compares it
/// with the `record-id` header of the record at a saved offset.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct RecordFingerprint(u128);

/// A topic that a batch sends to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Destination {
    /// The topic name.
    pub(crate) name: Topic,
    /// The Kafka id of the topic when the batch sent to it.
    pub(crate) id: TopicId,
}

/// The address of one record that a batch sent.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Output {
    /// The topic of the record.
    pub(crate) destination: Destination,
    /// The partition of the record.
    pub(crate) partition: Partition,
    /// The offset that Kafka acknowledged for the record.
    pub(crate) offset: Offset,
    /// The fingerprint of the identity of the record.
    pub(crate) record: RecordFingerprint,
}

/// The events that recovery may retire for a run.
///
/// A source never names the current message or the current timer of an
/// unfinished event, so recovery never retires an event that can still run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Source {
    /// The effective dedup ids of the completed calls, in offset order. A
    /// deferred reload keeps its identity override. The list is empty when a
    /// context commit in the first call publishes, so recovery retires no
    /// message. A context commit in a timer call also uses this form.
    Messages(Vec<MessageMarker>),
    /// A timer that fired. Only the final settlement of the timer event
    /// writes this form.
    Timer {
        /// The timer as it fired, with its tag. Retirement removes the timer
        /// only while it keeps this tag.
        fired: TimerEventRef,
        /// The event that a deferred retry loaded in place of the timer.
        reload: Option<Reload>,
    },
}

/// The keyed state of a run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Stage {
    /// The run changed no keyed state that needs a promote.
    Clean,
    /// The run staged changes under one stage id.
    Staged {
        /// The stage id of the attempt. Recovery matches only markers with
        /// this id.
        id: StageId,
        /// Each collection that the stage wrote, including a collection with
        /// only clears.
        collections: Arc<[(StateType, StateName)]>,
    },
}

/// One key run of a batch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Run {
    /// The key of the run. A run keeps its key also when no call completed.
    pub(crate) key: Key,
    /// The events of the run.
    pub(crate) source: Source,
    /// The keyed state of the run.
    pub(crate) stage: Stage,
    /// The records that the run sent, in call order. A repeated key and a
    /// tombstone each keep their own output.
    pub(crate) outputs: Vec<Output>,
}

/// What the owner of a segment must finish after the decision write.
///
/// The destinations of a decision are the distinct destinations of its
/// outputs.
///
/// **Invariant:** a decision has at least one run and fits the batch limits.
/// Each staged run names a collection, each output has a partition and an
/// offset of zero or more, and each topic name has one topic id. Only
/// [`Decision::new`] and the decoder create a decision, and both check this
/// invariant, so recovery reads only checked values.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Decision {
    /// The identity of the batch.
    batch: BatchId,
    /// The dedup version that derived the dedup ids of the runs.
    version: Arc<str>,
    /// The recovery deadline of the first decision of the batch. A
    /// replacement after a resend keeps it.
    deadline: CompactDateTime,
    /// The runs of the batch.
    runs: Vec<Run>,
}

impl SegmentKey {
    /// The key of the segment row of `partition` of `topic` for `group`.
    pub(crate) fn new(topic: Topic, partition: Partition, group: &str) -> Self {
        Self(partition_segment_id(topic, partition, group))
    }
}

impl BatchId {
    /// The identity of a new batch: a fresh random UUID, so no two batches
    /// share an identity.
    pub(crate) fn new() -> Self {
        Self(Uuid::new_v4())
    }
}

/// Only tests choose a batch id.
#[cfg(test)]
impl From<Uuid> for BatchId {
    fn from(id: Uuid) -> Self {
        Self(id)
    }
}

impl From<Uuid> for TopicId {
    fn from(id: Uuid) -> Self {
        Self(id)
    }
}

impl From<&RecordId> for RecordFingerprint {
    fn from(id: &RecordId) -> Self {
        Self(xxh3_128(id.as_str().as_bytes()))
    }
}
