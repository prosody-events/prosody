//! The errors of an outcome proof.

use crate::decision::{BatchId, SegmentKey};
use crate::error::{ClassifyError, ErrorCategory};
use crate::timers::datetime::CompactDateTimeError;
use crate::{Offset, Partition, Topic};
use rdkafka::error::KafkaError;
use std::fmt::{self, Display, Formatter};
use std::io;
use std::sync::Arc;
use thiserror::Error;

/// The coordinates of one output. A report names them, never a payload.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct At {
    /// The topic of the output.
    pub(crate) topic: Topic,
    /// The partition of the output.
    pub(crate) partition: Partition,
    /// The saved offset of the output.
    pub(crate) offset: Offset,
}

/// Why a proof stopped. No transaction can give this evidence, so recovery
/// must stop and keep the decision.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Reason {
    /// Some outputs committed and others did not.
    Mixed,
    /// The record at a saved offset has another identity.
    Mismatch,
    /// No record exists at a saved offset in the uncommitted log.
    Missing,
    /// A destination topic has another Kafka id, or no longer exists.
    TopicChanged,
    /// The log no longer holds a saved offset. Kafka deleted it, or the log
    /// ends before it.
    Truncated,
    /// The recovery deadline of the decision passed.
    Expired,
}

/// The error of an outcome proof.
#[derive(Debug, Error)]
pub(crate) enum OutcomeError {
    /// The evidence of the batch is inconsistent or gone. Prosody keeps the
    /// decision. An operator must inspect the batch.
    #[error(
        "Prosody cannot prove the Kafka outcome of transactional batch {batch:?} of segment \
         {segment:?}: {reason} at {at}. Recovery stops and keeps the decision"
    )]
    Stopped {
        /// The segment of the decision.
        segment: SegmentKey,
        /// The batch of the decision.
        batch: BatchId,
        /// Why the proof stopped.
        reason: Reason,
        /// The output where the proof stopped.
        at: At,
    },

    /// The aborted records of the batch exceed the call byte limit of the
    /// client. The decision stays. A client with a higher limit can recover
    /// the batch.
    #[error(
        "the aborted records of transactional batch {batch:?} of segment {segment:?} exceed the \
         call byte limit of {max_bytes} bytes at {at}. Prosody keeps the decision and tries again"
    )]
    Oversized {
        /// The segment of the decision.
        segment: SegmentKey,
        /// The batch of the decision.
        batch: BatchId,
        /// The output whose record passed the limit.
        at: At,
        /// The call byte limit of the client.
        max_bytes: usize,
    },

    /// A Kafka request failed.
    #[error("Kafka error: {0:#}")]
    Kafka(#[from] KafkaError),

    /// The system clock is outside the range of the deadline.
    #[error("cannot read the clock for the recovery deadline: {0:#}")]
    Clock(#[from] CompactDateTimeError),

    /// The thread for the reads did not start.
    #[error("failed to start the thread that reads the Kafka outcome: {0:#}")]
    Thread(Arc<io::Error>),

    /// The reads stopped with no answer.
    #[error("the reads of the Kafka outcome stopped with no answer")]
    Closed,

    /// Failed to retrieve the hostname for the consumer client id.
    #[error("failed to get hostname: {0:#}")]
    Hostname(Arc<whoami::Error>),
}

impl Display for At {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}:{}", self.topic, self.partition, self.offset)
    }
}

impl Display for Reason {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Mixed => "some outputs committed and others did not",
            Self::Mismatch => "the record at the saved offset has another identity",
            Self::Missing => "no record exists at the saved offset",
            Self::TopicChanged => "the topic has another Kafka id or no longer exists",
            Self::Truncated => "the log no longer holds the saved offset",
            Self::Expired => "the recovery deadline passed",
        })
    }
}

impl ClassifyError for OutcomeError {
    fn classify_error(&self) -> ErrorCategory {
        match self {
            Self::Stopped { .. } => ErrorCategory::Permanent,
            Self::Kafka(error) => error.classify_error(),
            Self::Clock(error) => error.classify_error(),
            Self::Oversized { .. } | Self::Thread(_) | Self::Closed => ErrorCategory::Transient,
            Self::Hostname(_) => ErrorCategory::Terminal,
        }
    }
}
