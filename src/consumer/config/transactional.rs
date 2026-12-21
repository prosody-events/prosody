//! The selection and the effective limits of transactional sends, which one
//! consumer checks and resolves before activation.

use super::ConsumerConfiguration;
use super::startup::MaxUncommitted;
use crate::ByteSize;
use crate::decision::limits::{
    Budget, DECISION_BYTES, DESTINATIONS, Limits, LimitsError, RUNS, TRANSACTION,
};
use thiserror::Error;
use validator::ValidationError;

/// The environment variable of `max_transactional_sends_per_call`.
const SENDS_VAR: &str = "PROSODY_MAX_TRANSACTIONAL_SENDS_PER_CALL";

/// The environment variable of `max_transactional_bytes_per_call`.
const BYTES_VAR: &str = "PROSODY_MAX_TRANSACTIONAL_BYTES_PER_CALL";

/// The default and the smallest `max_transactional_sends_per_call`.
pub(super) const MIN_SENDS_PER_CALL: usize = TRANSACTION.records;

/// The default and the smallest `max_transactional_bytes_per_call`.
pub(super) const MIN_BYTES_PER_CALL: ByteSize = ByteSize::bytes(TRANSACTION.bytes as u64);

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
    /// Reports `limits` for a consumer whose `max_uncommitted` resolves to
    /// `max_uncommitted`.
    pub(super) fn new(limits: Limits, max_uncommitted: MaxUncommitted) -> Self {
        let (call, queue) = (limits.call(), limits.queue());
        Self {
            target_records: TRANSACTION.records,
            target_bytes: TRANSACTION.bytes,
            target_decision_bytes: DECISION_BYTES,
            call_records: call.records,
            call_bytes: call.bytes,
            call_decision_bytes: limits.decision(),
            queue_records: queue.records,
            queue_bytes: queue.bytes,
            destinations: DESTINATIONS,
            ready_runs: RUNS.min(max_uncommitted.get()),
        }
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

/// The limits of one batch decision of `consumer`.
///
/// # Errors
///
/// [`TransactionalLimitError`] for a per-call setting that Prosody does not
/// support.
pub(crate) fn decision_limits(
    consumer: &ConsumerConfiguration,
) -> Result<Limits, TransactionalLimitError> {
    limits(
        consumer.max_transactional_sends_per_call,
        consumer.max_transactional_bytes_per_call,
    )
}

/// The limits of a consumer that allows `records` and `bytes` for one call.
/// Each sum and product is checked, and no value rounds down.
///
/// # Errors
///
/// [`TransactionalLimitError`] for a call limit below its target, or for a
/// limit that this platform cannot count.
fn limits(records: usize, bytes: ByteSize) -> Result<Limits, TransactionalLimitError> {
    let overflow = |setting, value| TransactionalLimitError::Overflow { setting, value };
    let call_bytes = usize::try_from(bytes.get()).map_err(|_| overflow(BYTES_VAR, bytes.get()))?;

    Limits::new(Budget {
        records,
        bytes: call_bytes,
    })
    .map_err(|error| match error {
        LimitsError::Below(call) if call.records < TRANSACTION.records => {
            TransactionalLimitError::BelowTarget {
                setting: SENDS_VAR,
                value: records as u64,
                minimum: MIN_SENDS_PER_CALL as u64,
            }
        }
        LimitsError::Below(_) => TransactionalLimitError::BelowTarget {
            setting: BYTES_VAR,
            value: bytes.get(),
            minimum: MIN_BYTES_PER_CALL.get(),
        },
        LimitsError::Overflow(_) => overflow(SENDS_VAR, records as u64),
    })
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
