//! Consumer and mode configuration, including shared keyed-state and dedup
//! settings.

use crate::ByteSize;
use crate::kafka::{validate_connections_max_idle, validate_millis};
use crate::loader::KafkaLoaderConfiguration;
use crate::otel::SpanRelation;
use crate::util::{
    from_duration_env_with_fallback, from_env, from_env_with_fallback, from_option_duration_env,
    from_option_env, from_option_env_or_file, from_option_env_with_fallback, from_optional_vec_env,
    from_vec_env, validate_at_least, validate_non_zero,
};
use derive_builder::Builder;
use std::time::Duration;
use validator::{Validate, ValidationError};

mod assignor;
mod builder;
mod modes;
pub(crate) mod startup;

pub use assignor::{Assignor, ParseAssignorError};
pub use builder::MockConfigurationError;
pub(crate) use builder::validate_selection;
pub(crate) use modes::TypedConsumerSetup;
pub use modes::{
    CommonConfiguration, ConsumerSetup, LowLatencyMiddlewareConfiguration,
    PipelineMiddlewareConfiguration,
};
pub use startup::StartupError;

/// Environment variable name for the Kafka consumer group ID.
const PROSODY_GROUP_ID: &str = "PROSODY_GROUP_ID";

/// Longest commit or statistics interval that librdkafka accepts. It also
/// limits the stall threshold, which the consumer adds to an instant.
const MAX_INTERVAL: Duration = Duration::from_hours(24);

/// Default prefetch of each partition. See
/// [`ConsumerConfiguration::partition_prefetch`].
const DEFAULT_PARTITION_PREFETCH: ByteSize = ByteSize::bytes(128 << 10_u32);

/// Smallest prefetch librdkafka accepts: its queue limit counts whole KiB.
const MIN_PARTITION_PREFETCH: u64 = 1 << 10_u32;

/// Largest prefetch librdkafka accepts as a partition fetch size.
const MAX_PARTITION_PREFETCH: u64 = 1_000_000_000;

/// Default size limit of one fetch response. See
/// [`ConsumerConfiguration::fetch_max_bytes`].
const DEFAULT_FETCH_MAX_BYTES: ByteSize = ByteSize::bytes(50 << 20_u32);

/// Smallest fetch response limit librdkafka accepts: the largest record it
/// accepts (`message.max.bytes`, 1 MB by default).
const MIN_FETCH_MAX_BYTES: u64 = 1_000_000;

/// Largest fetch response limit librdkafka accepts: the response also needs
/// 512 bytes of framing inside a 32-bit size.
const MAX_FETCH_MAX_BYTES: u64 = (1 << 31_u32) - 1 - 512;

/// Largest `max_uncommitted`, set or derived. The Kafka loader holds one
/// resolve batch of permits for each uncommitted message, so it holds at most
/// `MAX_UNCOMMITTED * RESOLVE_FANOUT` permits.
pub(crate) const MAX_UNCOMMITTED: usize = 1024;

/// Longest fetch wait. librdkafka warns unless the wait is at least one second
/// below its socket timeout, which keeps the 60-second default.
const MAX_FETCH_WAIT: Duration = Duration::from_secs(59);

/// Configuration for the Kafka consumer.
#[derive(Builder, Clone, Debug, Validate)]
#[validate(schema(function = "validate_selection"))]
pub struct ConsumerConfiguration {
    /// Maximum number of simultaneous Kafka transactions for this client.
    #[builder(default = "builder::concurrency()?")]
    #[validate(range(min = 1_usize, max = 65535_usize))]
    pub max_concurrent_transactions: usize,
    /// Maximum number of sends per selected call.
    #[builder(default = "1024")]
    #[validate(range(min = 1024_usize, max = 10000_usize))]
    pub max_transactional_sends_per_call: usize,

    /// Input topics whose context sends commit after keyed state.
    #[builder(default)]
    pub transactional_sends_from_topics: Vec<String>,

    /// List of Kafka bootstrap servers.
    ///
    /// Environment variable: `PROSODY_BOOTSTRAP_SERVERS`
    /// Default: None (must be specified)
    ///
    /// At least one server must be specified.
    #[builder(default = "from_vec_env(\"PROSODY_BOOTSTRAP_SERVERS\")?", setter(into))]
    #[validate(length(min = 1_u64))]
    pub bootstrap_servers: Vec<String>,

    /// Consumer group ID.
    ///
    /// Environment variable: `PROSODY_GROUP_ID`
    /// Default: None (must be specified)
    ///
    /// The group ID must be a non-empty string and should be unique for each
    /// logically separate consumer application. Consumers with the same group
    /// ID will form a consumer group and share the load of consuming topics.
    #[builder(default = "from_env(PROSODY_GROUP_ID)?", setter(into))]
    #[validate(length(min = 1_u64))]
    pub group_id: String,

    /// Rack of this consumer, sent to the brokers as librdkafka's
    /// `client.rack`.
    ///
    /// Environment variable: `PROSODY_KAFKA_RACK`, or `PROSODY_KAFKA_RACK_FILE`
    /// to name a file that holds the value
    /// Default: None
    ///
    /// When the value matches a broker's `broker.rack`, the consumer fetches
    /// from a replica in its own rack (KIP-392). The brokers must set
    /// `replica.selector.class` to
    /// `org.apache.kafka.common.replica.RackAwareReplicaSelector`. Otherwise,
    /// or when no replica is in the rack, the consumer fetches from the
    /// leader. The message loader uses the same rack.
    #[builder(
        default = "from_option_env_or_file(\"PROSODY_KAFKA_RACK\")?",
        setter(into)
    )]
    pub rack: Option<String>,

    /// Close a broker connection after this long without traffic.
    ///
    /// Environment variable: `PROSODY_KAFKA_CONNECTIONS_MAX_IDLE`
    /// Default: None
    ///
    /// Set it below the time after which the network drops an idle flow. The
    /// message loader and keyed-state setup use the same limit. See
    /// `CONFIGURATION.md` for when to set it.
    ///
    /// The accepted range is 62 seconds to about 24 days.
    #[builder(
        default = "from_option_duration_env(\"PROSODY_KAFKA_CONNECTIONS_MAX_IDLE\")?",
        setter(into)
    )]
    #[validate(custom(function = "validate_connections_max_idle"))]
    pub connections_max_idle: Option<Duration>,

    /// List of topics to subscribe to.
    ///
    /// Environment variable: `PROSODY_SUBSCRIBED_TOPICS`
    /// Default: no subscriptions
    #[builder(
        default = "from_optional_vec_env(\"PROSODY_SUBSCRIBED_TOPICS\")?.unwrap_or_default()",
        setter(into)
    )]
    pub subscribed_topics: Vec<String>,

    /// The partition assignor that the consumer asks the broker to use:
    /// `range` or `uniform`.
    ///
    /// Environment variable: `PROSODY_PARTITION_ASSIGNOR`
    /// Default: derived
    ///
    /// If you do not set it, the consumer uses `range` for two or more
    /// distinct subscribed topics or for a pattern, and `uniform` otherwise.
    /// When the consumers of a group ask for different assignors, the broker
    /// uses the one that most of them ask for. See [`Assignor`].
    #[builder(
        default = "from_option_env(\"PROSODY_PARTITION_ASSIGNOR\")?",
        setter(into)
    )]
    pub assignor: Option<Assignor>,

    /// Allowed event type prefixes.
    ///
    /// Environment variable: `PROSODY_ALLOWED_EVENTS`
    /// Default: None
    ///
    /// If specified, only messages with event types matching these prefixes
    /// will be processed. If not specified, all events are allowed.
    #[builder(
        default = "from_optional_vec_env(\"PROSODY_ALLOWED_EVENTS\")?",
        setter(into)
    )]
    #[validate(length(min = 1_u64))]
    pub allowed_events: Option<Vec<String>>,

    /// Maximum number of uncommitted messages.
    ///
    /// Environment variable: `PROSODY_MAX_UNCOMMITTED`
    /// Default: derived
    ///
    /// Controls the global limit of decoded messages in flight across all
    /// partitions. A message holds its slot from decode until its offset
    /// commits. At the limit, partitions stop reading, and their fetched
    /// records wait in librdkafka. See
    /// [`partition_prefetch`](Self::partition_prefetch).
    ///
    /// When runs are on, this value must be at least two times the run
    /// length, because a run needs room for its own messages and for the
    /// messages behind it. If it is lower, the consumer does not start. An
    /// unset `max_run_length` is half of this value, so only a set run length
    /// can break this rule. A value below `max_concurrency` logs a warning at
    /// start.
    ///
    /// If you do not set it, the consumer uses the largest of 64, two times
    /// `max_concurrency`, and two times a `max_run_length` that you set. With
    /// the default settings, the value is 64. Direct mode always uses 64.
    ///
    /// The value is from 1 to 1,024.
    #[builder(
        default = "from_option_env(\"PROSODY_MAX_UNCOMMITTED\")?",
        setter(into)
    )]
    #[validate(range(min = 1_usize, max = MAX_UNCOMMITTED))]
    pub max_uncommitted: Option<usize>,

    /// The bytes that each assigned partition fetches ahead of its handlers.
    ///
    /// Environment variable: `PROSODY_PARTITION_PREFETCH`
    /// Default: 128 KiB
    ///
    /// librdkafka stops fetching a partition when its queue holds this many
    /// bytes. One fetch adds at most this many bytes for a partition, but it
    /// always returns at least one record batch. So the fetched records of a
    /// partition take at most two times this value, plus one batch. This
    /// memory grows with the assigned partitions. A larger value lets a fast
    /// partition run longer between fetches. See
    /// [`fetch_wait`](Self::fetch_wait) for how often a full partition fetches
    /// again.
    ///
    /// Accepts a human-readable byte size such as `1 MiB`. A bare number is
    /// interpreted as bytes. The accepted range is 1 KiB to 1 GB.
    #[builder(
        default = "from_env_with_fallback(\"PROSODY_PARTITION_PREFETCH\", \
                   DEFAULT_PARTITION_PREFETCH)?",
        setter(into)
    )]
    #[validate(range(min = MIN_PARTITION_PREFETCH, max = MAX_PARTITION_PREFETCH))]
    pub partition_prefetch: ByteSize,

    /// The size limit of one fetch response from one broker, across all of
    /// its partitions.
    ///
    /// Environment variable: `PROSODY_FETCH_MAX_BYTES`
    /// Default: 50 MiB
    ///
    /// A fetch response holds the fetched records of many partitions until the
    /// partitions read them, so this limit also bounds the memory of each
    /// response. A response still returns one record batch that is larger.
    /// Each partition gets at most
    /// [`partition_prefetch`](Self::partition_prefetch) of a response.
    ///
    /// Accepts a human-readable byte size such as `16 MiB`. A bare number is
    /// interpreted as bytes. The accepted range is 1 MB to 2 GiB less 512
    /// bytes.
    #[builder(
        default = "from_env_with_fallback(\"PROSODY_FETCH_MAX_BYTES\", DEFAULT_FETCH_MAX_BYTES)?",
        setter(into)
    )]
    #[validate(range(min = MIN_FETCH_MAX_BYTES, max = MAX_FETCH_MAX_BYTES))]
    pub fetch_max_bytes: ByteSize,

    /// The longest time a broker holds a fetch request that finds no new
    /// records.
    ///
    /// Environment variable: `PROSODY_FETCH_WAIT`
    /// Default: 500 milliseconds
    ///
    /// librdkafka sends one fetch request at a time to each broker. It leaves a
    /// partition out of the next request when the partition's queue holds its
    /// [`partition_prefetch`](Self::partition_prefetch). If no other partition
    /// in that request gets new records, the broker holds the request for this
    /// wait. Only then can the full partition fetch again. So a partition that
    /// is behind fetches at least once per wait. A shorter wait shortens this
    /// delay, but an idle consumer then sends more requests to each broker.
    ///
    /// The accepted range is 1 millisecond to 59 seconds.
    #[builder(
        default = "from_duration_env_with_fallback(\"PROSODY_FETCH_WAIT\", \
                   Duration::from_millis(500))?",
        setter(into)
    )]
    #[validate(custom(function = "validate_fetch_wait"))]
    pub fetch_wait: Duration,

    /// Duration of inactivity allowed before considering a partition stalled.
    ///
    /// Environment variable: `PROSODY_STALL_THRESHOLD`
    /// Default: 5 minutes
    ///
    /// Used by the liveness probe to determine if a partition's processing has
    /// stalled. If message processing takes longer than this duration, the
    /// partition is considered stalled, and the liveness probe will report an
    /// unhealthy status.
    ///
    /// The accepted range is 1 millisecond to 24 hours.
    #[builder(
        default = "from_duration_env_with_fallback(\"PROSODY_STALL_THRESHOLD\", \
                   Duration::from_mins(5))?",
        setter(into)
    )]
    #[validate(custom(function = "validate_interval"))]
    pub stall_threshold: Duration,

    /// Timeout for partition shutdown.
    ///
    /// Environment variable: `PROSODY_SHUTDOWN_TIMEOUT`
    /// Default: 30 seconds
    ///
    /// Determines how long to wait for in-flight tasks to complete during
    /// partition shutdown. After this threshold is reached, any remaining
    /// tasks will be aborted. Each partition has its own budget. The value
    /// must be above zero.
    #[builder(
        default = "from_duration_env_with_fallback(\"PROSODY_SHUTDOWN_TIMEOUT\", \
                   Duration::from_secs(30))?",
        setter(into)
    )]
    #[validate(custom(
        function = "validate_non_zero",
        message = "PROSODY_SHUTDOWN_TIMEOUT is 0s, so Prosody cannot start. Set a duration above \
                   zero, such as 30s."
    ))]
    pub shutdown_timeout: Duration,

    /// Interval between poll operations.
    ///
    /// Environment variable: `PROSODY_POLL_INTERVAL`
    /// Default: 100 milliseconds
    ///
    /// Controls how often the consumer serves Kafka events, such as
    /// rebalances, and stores the offsets of finished messages. Each partition
    /// reads its records as soon as they arrive. The value must be above zero.
    #[builder(
        default = "from_duration_env_with_fallback(\"PROSODY_POLL_INTERVAL\", \
                   Duration::from_millis(100))?",
        setter(into)
    )]
    #[validate(custom(
        function = "validate_non_zero",
        message = "PROSODY_POLL_INTERVAL is 0s, so Prosody cannot start. Set a duration above \
                   zero, such as 100ms."
    ))]
    pub poll_interval: Duration,

    /// Interval between commit operations.
    ///
    /// Environment variable: `PROSODY_COMMIT_INTERVAL`
    /// Default: 1 second
    ///
    /// Controls how frequently offsets are auto-committed to Kafka. The
    /// accepted range is 1 millisecond to 24 hours.
    #[builder(
        default = "from_duration_env_with_fallback(\"PROSODY_COMMIT_INTERVAL\", \
                   Duration::from_secs(1))?",
        setter(into)
    )]
    #[validate(custom(function = "validate_interval"))]
    pub commit_interval: Duration,

    /// How often the consumer's Kafka client reports librdkafka statistics.
    ///
    /// Environment variable: `PROSODY_STATISTICS_INTERVAL`
    /// Default: 5 seconds
    ///
    /// Each report arrives as JSON that rdkafka parses on the poll thread, and
    /// it grows with the client's brokers, topics, and partitions. A shorter
    /// interval spends more poll-thread time on that parse.
    ///
    /// Reporting cannot be turned off. Reports drive the fetch-queue and
    /// metadata-age gauges. Raise the interval to make them cheaper. The
    /// accepted range is 1 millisecond to 24 hours.
    #[builder(
        default = "from_duration_env_with_fallback(\"PROSODY_STATISTICS_INTERVAL\", \
                   Duration::from_secs(5))?",
        setter(into)
    )]
    #[validate(custom(function = "validate_interval"))]
    pub statistics_interval: Duration,

    /// Use a mock consumer for testing purposes.
    ///
    /// Environment variable: `PROSODY_MOCK`
    /// Default: false
    ///
    /// When true, uses a mock Kafka cluster for testing instead of the
    /// configured bootstrap servers.
    #[builder(
        default = "from_env_with_fallback(\"PROSODY_MOCK\", false)?",
        setter(into)
    )]
    pub mock: bool,

    /// Port for the probe server.
    ///
    /// Environment variable: `PROSODY_PROBE_PORT`
    /// Default: Some(8000)
    ///
    /// If set, starts an HTTP server on this port for health and readiness
    /// probes. Set to None to disable the probe server.
    #[builder(
        default = "from_option_env_with_fallback(\"PROSODY_PROBE_PORT\", 8000)?",
        setter(into)
    )]
    pub probe_port: Option<u16>,

    #[builder(
        default = "from_duration_env_with_fallback(\"PROSODY_SLAB_SIZE\", \
                   Duration::from_hours(1))?",
        setter(into)
    )]
    /// Duration for timer slab partitioning.
    ///
    /// This setting controls how timers are partitioned into time-based slabs
    /// for efficient storage and retrieval. Smaller slabs provide more precise
    /// time ranges but increase metadata overhead, while larger slabs reduce
    /// overhead but may be less efficient for sparse timer patterns.
    ///
    /// # Recommended Values
    ///
    /// - **High-frequency timers**: 5-15 minutes
    /// - **Medium-frequency timers**: 15-60 minutes
    /// - **Low-frequency timers**: 1-4 hours
    ///
    /// # Default
    ///
    /// Defaults to 1 hour. The value must be at least 1 second, because a slab
    /// counts whole seconds.
    #[validate(custom(function = "validate_slab_size"))]
    pub slab_size: Duration,

    /// Span relation for message execution spans.
    ///
    /// Controls how the `receive` span connects to the `OTel` context
    /// propagated from the Kafka message producer.
    ///
    /// Environment variable: `PROSODY_MESSAGE_SPANS`
    /// Default: `child` (child-of relationship)
    #[builder(default = "from_env_with_fallback(\"PROSODY_MESSAGE_SPANS\", SpanRelation::Child)?")]
    pub message_spans: SpanRelation,

    /// Span relation for timer execution spans.
    ///
    /// Controls how timer spans connect to the `OTel` context stored when the
    /// timer was scheduled.
    ///
    /// Environment variable: `PROSODY_TIMER_SPANS`
    /// Default: `follows_from`
    #[builder(
        default = "from_env_with_fallback(\"PROSODY_TIMER_SPANS\", SpanRelation::FollowsFrom)?"
    )]
    pub timer_spans: SpanRelation,

    /// Tuning for the Kafka message loader (deferred-retry reload and
    /// keyed-state message resolution).
    ///
    /// The loader is consumer-wide and shares this struct's connection and
    /// concurrency settings; only its own knobs live here. Env-loaded like the
    /// rest of the configuration (`PROSODY_LOADER_*`).
    #[builder(default = "KafkaLoaderConfiguration::builder().build().map_err(|e| e.to_string())?")]
    #[validate(nested)]
    pub loader: KafkaLoaderConfiguration,
}

impl ConsumerConfiguration {
    /// Creates a new `ConsumerConfigurationBuilder`.
    ///
    /// This method provides a convenient way to start building a
    /// `ConsumerConfiguration` using the builder pattern.
    #[must_use]
    pub fn builder() -> ConsumerConfigurationBuilder {
        ConsumerConfigurationBuilder::default()
    }

    /// The assignor that the user set, or else the one that
    /// [`Assignor::for_topics`] derives from the subscribed topics.
    pub(crate) fn assignor(&self) -> Assignor {
        self.assignor
            .unwrap_or_else(|| Assignor::for_topics(&self.subscribed_topics))
    }
}

/// Validates a commit or statistics interval, or the stall threshold. A zero
/// interval stops commits or reports, and makes the heartbeat loops spin.
fn validate_interval(interval: &Duration) -> Result<(), ValidationError> {
    validate_millis(*interval, MAX_INTERVAL)
}

/// Validates the fetch wait. With a zero wait, an idle consumer sends fetch
/// requests without a pause.
fn validate_fetch_wait(wait: &Duration) -> Result<(), ValidationError> {
    validate_millis(*wait, MAX_FETCH_WAIT)
}

/// Rejects a slab size below one second.
fn validate_slab_size(size: &Duration) -> Result<(), ValidationError> {
    let reason = "Timer storage counts whole seconds";
    validate_at_least("PROSODY_SLAB_SIZE", *size, Duration::from_secs(1), reason)
}

#[cfg(test)]
mod tests;
