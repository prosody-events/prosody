//! Request admission errors and per-subsystem failures.

use crate::producer::ProducerError;
use crate::subsystem::SubsystemName;
use std::error::Error;
use thiserror::Error;

/// Why one requested subsystem produced no successful response.
#[derive(Debug, Error, PartialEq)]
pub enum ResponseError {
    /// The partition owner could not serve the query.
    #[error("partition owner unavailable")]
    Unavailable,
    /// The encoded query or reply exceeds the gRPC message limit.
    #[error("query or reply exceeds 4 MiB")]
    TooLarge,
    /// The handler returned an error.
    #[error("handler failed: {message}")]
    Handler {
        /// The handler's display text.
        message: String,
    },
    /// No response arrived before the deadline.
    #[error("no response arrived before the deadline")]
    Timeout,
    /// The caller and handler use different formats.
    #[error("caller and handler formats differ")]
    FormatMismatch,
    /// A request or response payload did not decode.
    #[error("cannot decode the request or response")]
    Malformed,
}

/// Why one complete request failed before it could return subsystem results.
///
/// This enum has no [`crate::error::ClassifyError`] impl on purpose. Nothing
/// retries a request for the caller, so a classification would have no
/// consumer.
#[derive(Debug, Error)]
pub enum RequestError<E: Error> {
    /// The query has no key to select a partition.
    #[error("a query requires a nonempty key")]
    EmptyKey,
    /// The request named no subsystem.
    #[error("a request must name at least one subsystem")]
    NoSubsystems,
    /// The request named one subsystem more than once.
    #[error("subsystem {name} occurs more than once")]
    DuplicateSubsystem {
        /// The repeated subsystem name.
        name: SubsystemName,
    },
    /// A caller-supplied header belongs to the request protocol.
    #[error("header {name} is reserved for response requests")]
    ReservedHeader {
        /// The reserved header name.
        name: String,
    },
    /// The timeout cannot be represented as a wire or runtime deadline.
    #[error("the request timeout is too large")]
    DeadlineOutOfRange,
    /// Registry shutdown has started.
    #[error("the requester is shutting down")]
    ShuttingDown,
    /// Payload encoding or Kafka delivery failed.
    #[error(transparent)]
    Produce(#[from] ProducerError<E>),
}
