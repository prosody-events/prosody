//! The selection and the effective limits of transactional sends, which one
//! consumer checks and resolves before activation.

use super::ConsumerConfiguration;
use super::startup::{MaxUncommitted, Producer, StartupRule};
use crate::batch::{CallLimitError, Weight, check_call};
use crate::decision::limits::{
    Budget, DECISION_BYTES, DESTINATIONS, Limits, LimitsError, TRANSACTION, metadata_budget,
};
use crate::decision::{Decision, Destination, Run, Stage, TransactionalSource};
use crate::high_level::mode::Mode;
use crate::state::StateName;
use crate::state::config::KeyedStateConfiguration;
use crate::state::registry::CommitMode;
use crate::{ByteSize, Key, Topic};
use thiserror::Error;
use validator::ValidationError;

/// The environment variable of `max_transactional_sends_per_call`.
const SENDS_VAR: &str = "PROSODY_MAX_TRANSACTIONAL_SENDS_PER_CALL";

/// The environment variable of `max_transactional_bytes_per_call`.
const BYTES_VAR: &str = "PROSODY_MAX_TRANSACTIONAL_BYTES_PER_CALL";

/// The default and the smallest `max_transactional_sends_per_call`.
pub(super) const MIN_SENDS_PER_CALL: usize = TRANSACTION.records;

/// The largest supported count of transactional sends in one call.
const MAX_SENDS_PER_CALL: usize = 10_000;

/// The only supported byte limit is the batch target.
pub(super) const BYTES_PER_CALL: ByteSize = ByteSize::bytes(TRANSACTION.bytes as u64);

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
    /// Reports the same limits that admission applies.
    pub(super) fn new(limits: Limits) -> Self {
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
            ready_runs: limits.ready_runs(),
        }
    }

    /// Checks the outputs of one call. Include each key, value and header
    /// in `bytes`. Use [`transactional_header_bytes`](crate::producer::ProducerConfiguration::transactional_header_bytes)
    /// for each record. Count each destination topic once.
    ///
    /// Also call [`Self::check_decision`] to check the source key and other
    /// metadata. A call can fit the output limits and exceed the decision
    /// limit.
    ///
    /// # Errors
    ///
    /// [`CallLimitError`] gives the first excess in records, bytes or topics.
    pub fn check_call(
        &self,
        records: usize,
        bytes: usize,
        destinations: usize,
    ) -> Result<(), CallLimitError> {
        let limit = Weight {
            records: self.call_records,
            bytes: self.call_bytes,
        };
        check_call(limit, records, bytes, destinations)
    }

    /// Returns the spare bytes in the decision for one call that runs alone.
    /// Check its outputs with [`Self::check_call`] first. A call without
    /// outputs needs no decision and leaves the whole budget available.
    ///
    /// Supply the source key and deduplication version. List each destination
    /// topic once. Include every collection that the call can stage.
    /// Use the longest names and key that the call can use for a worst case.
    ///
    /// # Errors
    ///
    /// [`CallLimitError`] reports excess records, topics or metadata bytes.
    pub fn check_decision(
        &self,
        records: usize,
        source: TransactionalSource,
        key: &Key,
        version: &str,
        destinations: &[Topic],
        collections: &[StateName],
    ) -> Result<usize, CallLimitError> {
        self.check_call(records, 0, destinations.len())?;
        if records == 0 {
            return Ok(self.call_decision_bytes);
        }

        let available = metadata_budget(self.call_decision_bytes, records);
        let run = Run::planned_len(key, source.encoded_len(), Stage::staged_len(collections));
        let topics: usize = destinations
            .iter()
            .map(|&name| Destination { name }.encoded_len())
            .sum();
        let required = Decision::header_len(version) + topics + run;
        available
            .checked_sub(required)
            .ok_or(CallLimitError::Metadata {
                required,
                available,
            })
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
    let records = consumer.max_transactional_sends_per_call;
    let bytes = consumer.max_transactional_bytes_per_call;
    let overflow = |setting, value| TransactionalLimitError::Overflow { setting, value };
    let call_bytes = usize::try_from(bytes.get()).map_err(|_| overflow(BYTES_VAR, bytes.get()))?;

    let limits = Limits::new(Budget {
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
            minimum: BYTES_PER_CALL.get(),
        },
        LimitsError::Overflow(_) => overflow(SENDS_VAR, records as u64),
    })?;

    if records > MAX_SENDS_PER_CALL {
        return Err(TransactionalLimitError::AboveMaximum {
            setting: SENDS_VAR,
            value: records as u64,
            maximum: MAX_SENDS_PER_CALL as u64,
        });
    }
    if bytes.get() > BYTES_PER_CALL.get() {
        return Err(TransactionalLimitError::AboveMaximum {
            setting: BYTES_VAR,
            value: bytes.get(),
            maximum: BYTES_PER_CALL.get(),
        });
    }
    // A derived value is at least 64, so only an explicit value can lower the
    // target.
    let max_uncommitted = MaxUncommitted::without_scheduler(consumer);
    Ok(limits.with_max_uncommitted(max_uncommitted.get()))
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

/// Checks the rules that a transactional selection needs beside its topics.
/// The consumer needs a transactional `producer` in the pipeline mode. Each
/// state collection must be read-committed and have no TTL, because recovery
/// reads the staged cells of a decided batch until its deadline. A consumer
/// without a selection breaks no rule.
///
/// Returns the broken producer rule and the first broken collection rule.
pub(crate) fn check_sends(
    consumer: &ConsumerConfiguration,
    keyed_state: &KeyedStateConfiguration,
    producer: Producer,
) -> [Option<StartupRule>; 2] {
    if consumer.transactional_sends_from_topics.is_empty() {
        return [None, None];
    }
    let producer = match producer {
        Producer::Missing => Some(StartupRule::NoProducer),
        Producer::Present(Mode::Pipeline) => None,
        Producer::Present(mode) => Some(StartupRule::Mode(mode)),
    };
    let collection = keyed_state.definitions().find_map(|(name, definition)| {
        match (definition.commit_mode, definition.ttl) {
            (CommitMode::ReadUncommitted, _) => Some(StartupRule::Uncommitted(name)),
            (CommitMode::ReadCommitted, Some(_)) => Some(StartupRule::Ttl(name)),
            (CommitMode::ReadCommitted, None) => None,
        }
    });
    [producer, collection]
}

/// A per-call limit of transactional sends that Prosody does not support.
#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
pub enum TransactionalLimitError {
    /// The limit is below the target of one batch.
    #[error(
        "{setting} is {value}, so Prosody cannot start. One call must allow at least the target \
         of one batch. Set {minimum} to use that target."
    )]
    BelowTarget {
        /// The environment variable of the setting.
        setting: &'static str,
        /// The value of the setting.
        value: u64,
        /// The smallest value that Prosody accepts.
        minimum: u64,
    },

    /// The limit exceeds the maximum that this release supports.
    #[error("{setting} is {value}, so Prosody cannot start. The maximum is {maximum}.")]
    AboveMaximum {
        /// The environment variable of the setting.
        setting: &'static str,
        /// The value of the setting.
        value: u64,
        /// The largest value that Prosody accepts.
        maximum: u64,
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
