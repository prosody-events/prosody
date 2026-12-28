//! The failure of a prepare.

use crate::batch::CallLimitError;
use crate::decision::InvalidDecision;
use crate::error::{ClassifyError, ErrorCategory, Release};
use crate::producer::transaction::{CapacityError, LeaseError, SendError, TransactionError};
use std::sync::Arc;
use thiserror::Error;

/// A failed prepare.
#[derive(Debug, Error)]
pub(crate) enum PartitionError {
    /// The records break a limit of one batch decision.
    #[error(transparent)]
    Invalid(#[from] InvalidDecision),

    /// The records break a limit that each send checks before the prepare.
    /// This is a defect.
    #[error("a prepare broke a limit that each send checks: {0}")]
    Unchecked(InvalidDecision),

    /// The records do not wait for the client capacity, or exceed it. The
    /// queue of a client holds at least one call, so a checked call that
    /// exceeds it is a defect.
    #[error(transparent)]
    Capacity(#[from] CapacityError),

    /// No producer began the transaction.
    #[error(transparent)]
    Lease(#[from] LeaseError),

    /// A record failed.
    #[error(transparent)]
    Send(SendError),

    /// The lease did not place each record once. This is a defect.
    #[error("the producer did not place each record of the transaction once")]
    Unplaced,

    /// The cancel signal of the attempt stopped the prepare.
    #[error("the attempt stopped before every record arrived")]
    Cancelled,

    /// The consumer gave up the partition, so the partition publishes nothing
    /// more in this assignment. Nothing failed.
    #[error("{0}")]
    Released(Release),

    /// An earlier failure stopped the partition, so the partition publishes
    /// nothing more in this assignment. See [`Coordinator`](super::Coordinator).
    #[error(transparent)]
    Stopped(StopCause),

    /// The run exceeds the limits of one call. The held work refuses such a
    /// call first, so this shows a defect.
    #[error(transparent)]
    Refused(CallLimitError),

    /// The batch of the run failed. Every member of the batch that the
    /// failure concerns gets the same error.
    #[error(transparent)]
    Shared(Arc<PartitionError>),
}

/// The failure that stopped a partition. Every later error of the assignment
/// carries it, so no log hides it.
#[derive(Clone, Debug, Error)]
pub(crate) enum StopCause {
    /// A transactional send failed.
    #[error("an earlier failure stopped this partition: {0}")]
    Send(Arc<PartitionError>),

    /// Kafka did not commit a decided transaction.
    #[error("Kafka did not commit an earlier transaction of this partition: {0}")]
    Commit(Arc<TransactionError>),

    /// The coordinator recorded no failure.
    #[error(
        "a transactional batch of this partition stopped before it finished. Look for earlier \
         errors of this partition"
    )]
    Unknown,
}

impl PartitionError {
    /// The error behind an `Arc`, for each member that gets it.
    pub(super) fn shared(self) -> Arc<Self> {
        match self {
            Self::Shared(error) => error,
            error => Arc::new(error),
        }
    }

    /// Whether the error reports that the partition stopped, that the client
    /// lost it, or that the client closed. Another failure or a release
    /// caused it.
    pub(super) fn reports_stop(&self) -> bool {
        match self {
            Self::Released(_)
            | Self::Stopped(_)
            | Self::Lease(LeaseError::Revoked)
            | Self::Capacity(CapacityError::Closed(_)) => true,
            Self::Shared(error) => error.reports_stop(),
            _ => false,
        }
    }
}

impl ClassifyError for PartitionError {
    fn classify_error(&self) -> ErrorCategory {
        match self {
            // A capacity excess is a defect, and a closed capacity means
            // that the client stopped.
            Self::Unchecked(_)
            | Self::Capacity(CapacityError::Exceeded | CapacityError::Closed(_))
            | Self::Released(_)
            | Self::Stopped(_)
            | Self::Unplaced
            | Self::Lease(LeaseError::Revoked) => ErrorCategory::Terminal,
            Self::Send(SendError::Unreserved) => ErrorCategory::Permanent,
            // A call or a decision over its limits shows a limit that does not
            // match the handler. No data is corrupt, so the key retries.
            Self::Invalid(_)
            | Self::Refused(_)
            | Self::Lease(LeaseError::Pool(_) | LeaseError::Begin(_))
            | Self::Cancelled
            | Self::Send(SendError::Clock(_) | SendError::Invalid { .. }) => {
                ErrorCategory::Transient
            }
            Self::Send(SendError::Kafka(error)) => error.classify_error(),
            Self::Shared(error) => error.classify_error(),
        }
    }

    fn released(&self) -> Option<Release> {
        match self {
            Self::Released(release) => Some(*release),
            Self::Shared(error) => error.released(),
            _ => None,
        }
    }
}
