//! The destination topics that a client verified for transactional sends.
//!
//! Recovery reads the records of a batch at their saved offsets until the
//! deadline of the batch. So each destination must keep its records for the
//! recovery window. A client checks each topic at its first send, and then
//! keeps the name in a bounded cache. A send to a cached topic does no I/O.
//! Recovery checks the destinations of a decided batch again, past the cache.

use crate::Topic;
use crate::consumer::startup::CLOCK_MARGIN;
use crate::error::{ClassifyError, ErrorCategory};
use crate::kafka::LogContext;
use quick_cache::sync::Cache;
use rdkafka::admin::{AdminClient, AdminOptions, ConfigResource, ResourceSpecifier};
use rdkafka::error::KafkaError;
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;
use tokio::task::spawn_blocking;

/// The most topic names that one client keeps as verified. A miss checks the
/// topic again, so the bound limits only memory.
const CAPACITY: usize = 1_024;

/// The longest wait of one request of a check.
pub(crate) const CHECK_WAIT: Duration = Duration::from_secs(10);

/// The destination topics that the client verified. Clones share the cache.
#[derive(Clone)]
pub(crate) struct Destinations(Arc<Cache<Topic, ()>>);

/// The settings of one destination topic that its check reads.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct TopicSettings {
    /// `retention.ms`. `-1` keeps records without a time limit.
    pub(crate) retention_ms: Option<i64>,
    /// `retention.bytes`. `-1` keeps records without a size limit.
    pub(crate) retention_bytes: Option<i64>,
    /// `cleanup.policy`, such as `delete` or `compact,delete`.
    pub(crate) cleanup_policy: String,
    /// `min.compaction.lag.ms`.
    pub(crate) min_compaction_lag_ms: Option<i64>,
    /// The partition count from the topic metadata.
    pub(crate) partitions: usize,
}

impl Destinations {
    /// An empty cache.
    pub(crate) fn new() -> Self {
        Self(Arc::new(Cache::new(CAPACITY)))
    }

    /// Whether the client verified `topic`.
    pub(crate) fn verified(&self, topic: Topic) -> bool {
        self.0.get(&topic).is_some()
    }

    /// Records that `topic` passed its check.
    pub(crate) fn insert(&self, topic: Topic) {
        self.0.insert(topic, ());
    }
}

impl TopicSettings {
    /// Checks that the topic keeps each record for at least `window` plus
    /// [`CLOCK_MARGIN`], because Kafka measures age from record timestamps.
    /// A byte limit always fails: Prosody does not know the peak traffic of a
    /// partition, so no byte limit is provably safe.
    ///
    /// # Errors
    ///
    /// Returns [`DestinationError`] for a topic without partitions, or for the
    /// first setting that can remove a record before the deadline of its
    /// batch.
    pub(crate) fn check(&self, topic: Topic, window: Duration) -> Result<(), DestinationError> {
        let required = window.saturating_add(CLOCK_MARGIN);
        let required_ms = i64::try_from(required.as_millis()).unwrap_or(i64::MAX);
        let shorter = |ms: i64| ms != -1 && ms < required_ms;
        if self.partitions == 0 {
            return Err(DestinationError::Missing(topic));
        }
        if self.retention_ms.is_some_and(shorter) {
            let needed = format!("-1 or at least {required_ms}");
            return Err(DestinationError::Time {
                topic,
                setting: "retention.ms",
                needed,
            });
        }
        if self.retention_bytes.is_some_and(|bytes| bytes != -1) {
            return Err(DestinationError::Bytes(topic));
        }
        let compacts = (self.cleanup_policy.split(',')).any(|policy| policy.trim() == "compact");
        if compacts && self.min_compaction_lag_ms.is_none_or(|ms| ms < required_ms) {
            return Err(DestinationError::Time {
                topic,
                setting: "min.compaction.lag.ms",
                needed: format!("at least {required_ms}"),
            });
        }
        Ok(())
    }

    /// The settings in `resource`, with the partition count `partitions`.
    fn new(resource: &ConfigResource, partitions: usize) -> Self {
        let value = |name| resource.get(name)?.value.clone();
        let number = |name| value(name)?.parse().ok();
        Self {
            retention_ms: number("retention.ms"),
            retention_bytes: number("retention.bytes"),
            cleanup_policy: value("cleanup.policy").unwrap_or_default(),
            min_compaction_lag_ms: number("min.compaction.lag.ms"),
            partitions,
        }
    }
}

/// Reads the settings and the partition count of `topic` through `admin`.
/// Each request waits at most [`CHECK_WAIT`], and the metadata read runs on
/// a blocking thread.
///
/// # Errors
///
/// Returns [`DestinationError::Kafka`] when a request fails, and
/// [`DestinationError::Missing`] when Kafka does not describe the topic.
pub(crate) async fn describe(
    admin: Arc<AdminClient<LogContext>>,
    topic: Topic,
) -> Result<TopicSettings, DestinationError> {
    let options = AdminOptions::new().request_timeout(Some(CHECK_WAIT));
    let specifier = ResourceSpecifier::Topic(topic.as_ref());
    let described = admin.describe_configs([&specifier], &options).await?;
    let Some(Ok(resource)) = described.first() else {
        return Err(DestinationError::Missing(topic));
    };

    let reader = Arc::clone(&admin);
    let read = move || {
        reader
            .inner()
            .fetch_metadata(Some(topic.as_ref()), CHECK_WAIT)
    };
    let metadata = spawn_blocking(read)
        .await
        .map_err(|_| KafkaError::Canceled)??;
    let partitions = (metadata.topics().first()).map_or(0, |topic| topic.partitions().len());
    Ok(TopicSettings::new(resource, partitions))
}

/// A destination topic that cannot take transactional sends.
#[derive(Debug, Error)]
pub(crate) enum DestinationError {
    /// Kafka does not know the topic, or the topic has no partitions.
    #[error(
        "Prosody cannot send transactionally to {0}: Kafka does not describe the topic. Create it \
         before you send to it."
    )]
    Missing(Topic),

    /// A time setting of the topic can remove a record before the deadline
    /// of its batch.
    #[error(
        "Prosody cannot send transactionally to {topic}: its {setting} can remove a record before \
         recovery reads it. Set {setting} to {needed}, or shorten \
         PROSODY_TRANSACTIONAL_RECOVERY_WINDOW."
    )]
    Time {
        /// The topic.
        topic: Topic,
        /// The name of the setting.
        setting: &'static str,
        /// The value that the topic needs.
        needed: String,
    },

    /// The topic has a byte limit, which no time window can prove.
    #[error(
        "Prosody cannot send transactionally to {0}: its retention.bytes is a byte limit, and \
         Prosody cannot prove a byte limit against the recovery window. Set retention.bytes to -1."
    )]
    Bytes(Topic),

    /// A request to Kafka failed.
    #[error("Prosody cannot read the settings of a destination topic: {0:#}")]
    Kafka(#[from] KafkaError),
}

/// An operator can fix each failure without a restart, so a send retries.
impl ClassifyError for DestinationError {
    fn classify_error(&self) -> ErrorCategory {
        ErrorCategory::Transient
    }
}

#[cfg(test)]
mod tests;
