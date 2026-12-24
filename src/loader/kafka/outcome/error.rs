//! The errors of an outcome proof.

use super::super::KafkaLoaderError;
use crate::decision::{BatchId, SegmentKey};
use crate::error::{ClassifyError, ErrorCategory};
use crate::{Offset, Partition, Topic};
use std::fmt::{self, Display, Formatter};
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

    /// The loader could not read a saved offset.
    #[error(transparent)]
    Loader(#[from] KafkaLoaderError),

    /// The reads stopped with no answer.
    #[error("the reads of the Kafka outcome stopped with no answer")]
    Closed,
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
        })
    }
}

impl ClassifyError for OutcomeError {
    fn classify_error(&self) -> ErrorCategory {
        match self {
            Self::Stopped { .. } => ErrorCategory::Permanent,
            Self::Loader(error) => error.classify_error(),
            Self::Oversized { .. } | Self::Closed => ErrorCategory::Transient,
        }
    }
}
