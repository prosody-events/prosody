//! The selection and the effective limits of transactional sends, which one
//! consumer checks and resolves before activation.

use super::ConsumerConfiguration;
use super::startup::MaxUncommitted;
use crate::ByteSize;
use thiserror::Error;
use validator::ValidationError;

/// The environment variable of `max_transactional_sends_per_call`.
const SENDS_VAR: &str = "PROSODY_MAX_TRANSACTIONAL_SENDS_PER_CALL";

/// The environment variable of `max_transactional_bytes_per_call`.
const BYTES_VAR: &str = "PROSODY_MAX_TRANSACTIONAL_BYTES_PER_CALL";

/// The most records that one batch combines.
const TARGET_RECORDS: usize = 1_024;

/// The most output bytes that one batch combines.
const TARGET_BYTES: usize = 8 << 20_u32;

/// The largest decision of a combined batch.
const TARGET_DECISION_BYTES: usize = 64 << 10_u32;

/// The fewest queued and in-flight records of one client: eight batches.
const QUEUE_RECORDS: usize = 8 * TARGET_RECORDS;

/// The fewest queued and in-flight output bytes of one client: eight batches.
const QUEUE_BYTES: usize = 8 * TARGET_BYTES;

/// The most distinct destination topics of one transaction.
const DESTINATIONS: usize = 32;

/// The most ready runs of one source partition, before `max_uncommitted`.
const READY_RUNS: usize = 64;

/// The bytes of one record pointer of a decision, with its fixed-width offset.
const POINTER_BYTES: usize = 32;

/// The default and the smallest `max_transactional_sends_per_call`.
pub(super) const MIN_SENDS_PER_CALL: usize = TARGET_RECORDS;

/// The default and the smallest `max_transactional_bytes_per_call`.
pub(super) const MIN_BYTES_PER_CALL: ByteSize = ByteSize::bytes(TARGET_BYTES as u64);

/// The effective limits of the transactional sends of one consumer.
///
/// A batch combines ready runs only up to the targets. One handler call can
/// use up to the call limits, and then runs alone in its batch. A larger call
/// limit never raises a target. The client queue always holds at least one
/// whole call. Byte counts include the key, the value, and each header name
/// and value of a record, before compression.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct TransactionalSendLimits {
    /// The most records that one batch combines: 1,024.
    pub target_records: usize,
    /// The most output bytes that one batch combines: 8 MiB.
    pub target_bytes: usize,
    /// The largest decision of a combined batch: 64 KiB.
    pub target_decision_bytes: usize,
    /// The most records of one handler call.
    pub call_records: usize,
    /// The most output bytes of one handler call.
    pub call_bytes: usize,
    /// The largest decision of a batch that holds one call at its limit.
    pub call_decision_bytes: usize,
    /// The most queued and in-flight records of the client.
    pub queue_records: usize,
    /// The most queued and in-flight output bytes of the client.
    pub queue_bytes: usize,
    /// The most distinct destination topics of one transaction.
    pub destinations: usize,
    /// The most ready runs of one source partition.
    pub ready_runs: usize,
}

impl TransactionalSendLimits {
    /// Resolves the limits of a consumer that allows `records` and `bytes` for
    /// one call. Each sum and product is checked, and no value rounds down.
    ///
    /// # Errors
    ///
    /// [`TransactionalLimitError`] for a call limit below its target, or for a
    /// limit that this platform cannot count.
    pub(super) fn resolve(
        records: usize,
        bytes: ByteSize,
        max_uncommitted: MaxUncommitted,
    ) -> Result<Self, TransactionalLimitError> {
        if records < MIN_SENDS_PER_CALL {
            return Err(TransactionalLimitError::BelowTarget {
                setting: SENDS_VAR,
                value: records as u64,
                minimum: MIN_SENDS_PER_CALL as u64,
            });
        }
        if bytes.get() < MIN_BYTES_PER_CALL.get() {
            return Err(TransactionalLimitError::BelowTarget {
                setting: BYTES_VAR,
                value: bytes.get(),
                minimum: MIN_BYTES_PER_CALL.get(),
            });
        }

        let call_decision_bytes =
            decision_bytes(records).ok_or(TransactionalLimitError::Overflow {
                setting: SENDS_VAR,
                value: records as u64,
            })?;
        let call_bytes =
            usize::try_from(bytes.get()).map_err(|_| TransactionalLimitError::Overflow {
                setting: BYTES_VAR,
                value: bytes.get(),
            })?;

        Ok(Self {
            target_records: TARGET_RECORDS,
            target_bytes: TARGET_BYTES,
            target_decision_bytes: TARGET_DECISION_BYTES,
            call_records: records,
            call_bytes,
            call_decision_bytes,
            queue_records: QUEUE_RECORDS.max(records),
            queue_bytes: QUEUE_BYTES.max(call_bytes),
            destinations: DESTINATIONS,
            ready_runs: READY_RUNS.min(max_uncommitted.get()),
        })
    }

    /// Checks whether one call with `records` records of `bytes` bytes and
    /// `destinations` distinct topics fits these limits, before any producer
    /// exists. Count bytes as [`TransactionalSendLimits`] states, with every
    /// framework header that the producer adds. Admission applies the same
    /// limits. A call that fits by count can still fail by bytes.
    ///
    /// # Errors
    ///
    /// [`CallLimitError`] for the first limit that the call exceeds, in the
    /// order records, bytes, destinations. It reports the required and the
    /// available amount.
    pub fn check_call(
        &self,
        records: usize,
        bytes: usize,
        destinations: usize,
    ) -> Result<(), CallLimitError> {
        let (available, required) = (self.call_records, records);
        if required > available {
            return Err(CallLimitError::Records {
                required,
                available,
            });
        }
        let (available, required) = (self.call_bytes, bytes);
        if required > available {
            return Err(CallLimitError::Bytes {
                required,
                available,
            });
        }
        let (available, required) = (self.destinations, destinations);
        if required > available {
            return Err(CallLimitError::Destinations {
                required,
                available,
            });
        }
        Ok(())
    }
}

/// The decision limit of a call of `records` sends: the target decision plus
/// one pointer for each record above the target. It returns `None` below the
/// target or on overflow. It repeats the size rule of the decision codec.
/// Replace it with the codec's own function when the codec exports one.
fn decision_bytes(records: usize) -> Option<usize> {
    let extra = records.checked_sub(TARGET_RECORDS)?;
    extra
        .checked_mul(POINTER_BYTES)?
        .checked_add(TARGET_DECISION_BYTES)
}

/// Rejects a transactional selection that names a pattern, a topic twice, or
/// a topic outside the subscribed topics. Also rejects the per-call limits that
/// [`ConsumerConfiguration::transactional_send_limits`] rejects.
pub(super) fn validate_transactional(
    config: &ConsumerConfiguration,
) -> Result<(), ValidationError> {
    let selected = &config.transactional_sends_from_topics;
    for (index, topic) in selected.iter().enumerate() {
        let (reason, fix) = if topic.starts_with('^') {
            ("is a pattern", "Name each topic")
        } else if selected[..index].contains(topic) {
            ("appears twice", "Name each topic once")
        } else if !config.subscribed_topics.contains(topic) {
            ("is not a subscribed topic", "Subscribe to it, or remove it")
        } else {
            continue;
        };
        let message = format!(
            "PROSODY_TRANSACTIONAL_SENDS_FROM_TOPICS names {topic}, which {reason}, so Prosody \
             cannot start. {fix}."
        );
        return Err(
            ValidationError::new("transactional_sends_from_topics").with_message(message.into())
        );
    }

    config
        .transactional_send_limits()
        .map(drop)
        .map_err(|error| {
            ValidationError::new("transactional_send_limits").with_message(error.to_string().into())
        })
}

/// A per-call limit of transactional sends that Prosody does not support.
#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
pub enum TransactionalLimitError {
    /// The limit is below the target of one batch.
    #[error(
        "{setting} is {value}, so Prosody cannot start. One call must allow at least the target \
         of one batch. Set {minimum} or more."
    )]
    BelowTarget {
        /// The environment variable of the setting.
        setting: &'static str,
        /// The value of the setting.
        value: u64,
        /// The smallest value that Prosody accepts.
        minimum: u64,
    },

    /// A limit derived from the setting does not fit in a machine word.
    #[error(
        "{setting} is {value}, so Prosody cannot start. The limits of one call do not fit in a \
         machine word. Set a smaller value."
    )]
    Overflow {
        /// The environment variable of the setting.
        setting: &'static str,
        /// The value of the setting.
        value: u64,
    },
}

/// A call that exceeds a limit of [`TransactionalSendLimits`]. Prosody rejects
/// such a call before its decision. A retry of the same size fails again.
#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
pub enum CallLimitError {
    /// The call has more records than `max_transactional_sends_per_call`.
    #[error(
        "one call sends {required} records, but PROSODY_MAX_TRANSACTIONAL_SENDS_PER_CALL allows \
         {available}. Raise the setting, or send fewer records from one call."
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
         {available}. Raise the setting, or send fewer bytes from one call."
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
}
