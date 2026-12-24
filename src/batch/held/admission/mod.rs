//! The admission rule of transactional sends.
//!
//! [`check_call`] decides whether one call fits alone. The held work checks
//! each send of a call with it while the handler runs, and admission checks
//! each run with it before the batch takes the run.

mod runs;
#[cfg(test)]
mod tests;

pub(crate) use runs::{Admission, Size, admit};

use super::Weight;
use crate::decision::limits::Budget;
pub(crate) use crate::decision::limits::DESTINATIONS;
use thiserror::Error;

impl From<Budget> for Weight {
    fn from(budget: Budget) -> Self {
        Self {
            records: budget.records,
            bytes: budget.bytes,
        }
    }
}

/// Checks whether `records` records of `bytes` bytes to `destinations`
/// distinct topics fit in `limit` and in the destinations of one
/// transaction. This is the only comparison of a call with its limits.
///
/// # Errors
///
/// [`CallLimitError`] for the first limit that the call exceeds, in the order
/// records, bytes, destinations.
pub(crate) fn check_call(
    limit: Weight,
    records: usize,
    bytes: usize,
    destinations: usize,
) -> Result<(), CallLimitError> {
    if records > limit.records {
        return Err(CallLimitError::Records {
            required: records,
            available: limit.records,
        });
    }
    if bytes > limit.bytes {
        return Err(CallLimitError::Bytes {
            required: bytes,
            available: limit.bytes,
        });
    }
    if destinations > DESTINATIONS {
        return Err(CallLimitError::Destinations {
            required: destinations,
            available: DESTINATIONS,
        });
    }
    Ok(())
}

/// A call that exceeds a limit of one transactional call. Prosody rejects
/// such a call before its decision. A retry of the same size fails again,
/// except after [`Self::Run`].
#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
pub enum CallLimitError {
    /// The call has more records than `max_transactional_sends_per_call`.
    #[error(
        "one call sends {required} records, but PROSODY_MAX_TRANSACTIONAL_SENDS_PER_CALL allows \
         {available}. Send fewer records from one call."
    )]
    Records {
        /// The records of the call.
        required: usize,
        /// The records that one call can send.
        available: usize,
    },

    /// The call has more bytes than `max_transactional_bytes_per_call`.
    #[error(
        "one call sends {required} bytes, but PROSODY_MAX_TRANSACTIONAL_BYTES_PER_CALL allows \
         {available}. Send fewer bytes from one call."
    )]
    Bytes {
        /// The bytes of the call, with all headers.
        required: usize,
        /// The bytes that one call can send.
        available: usize,
    },

    /// The call sends to more distinct topics than one transaction allows.
    #[error(
        "one call sends to {required} topics, but one transaction allows {available}. Send to \
         fewer topics from one call."
    )]
    Destinations {
        /// The distinct destination topics of the call.
        required: usize,
        /// The distinct destination topics of one transaction.
        available: usize,
    },

    /// The decision cannot fit its metadata after the output pointers.
    #[error(
        "the call needs {required} bytes of decision metadata, but only {available} bytes remain. \
         Reduce the record count or the metadata."
    )]
    Metadata {
        /// The number of bytes that the metadata needs.
        required: usize,
        /// The number of bytes left after the output pointers.
        available: usize,
    },

    /// The call fits alone, but with the sends of the earlier calls of its
    /// run it exceeds the limits of one transaction. The call fails, also
    /// when its handler ignores this error. Prosody then settles the earlier
    /// calls and runs this call again alone.
    #[error(
        "the earlier calls of this run and this call send more than one transaction allows. \
         Prosody settles the earlier calls and runs this call again alone."
    )]
    Run,
}
