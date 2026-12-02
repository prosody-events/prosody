use std::time::Duration;

use derive_builder::Builder;
use thiserror::Error;
use validator::Validate;

use super::loader_capacity;
use crate::cassandra::validate_ttl;
use crate::consumer::ConsumerConfiguration;
use crate::otel::SpanRelation;
use crate::subsystem::SubsystemName;
use crate::util::{from_duration_env_with_fallback, from_env_with_fallback};

/// Internal Kafka loader settings derived from consumer configuration.
#[derive(Clone, Debug)]
pub struct LoaderConfiguration {
    /// Kafka broker addresses.
    ///
    /// List of host:port pairs for initial connection to the Kafka cluster.
    pub bootstrap_servers: Vec<String>,

    /// Consumer group ID base name. The loader appends `.loader`.
    pub group_id: String,

    /// Rack sent as librdkafka's `client.rack`, so a fetch can use a replica
    /// in the same rack. See [`ConsumerConfiguration::rack`].
    pub rack: Option<String>,

    /// Idle limit for broker connections. See
    /// [`ConsumerConfiguration::connections_max_idle`].
    pub connections_max_idle: Option<Duration>,

    /// Maximum number of loaded messages retained by callers.
    ///
    /// Controls the semaphore and request-channel capacity.
    pub max_permits: usize,

    /// Maximum number of records in the memory tier. See
    /// [`KafkaLoaderConfiguration::cache_size`].
    pub cache_size: usize,

    /// How long the Cassandra tier keeps a record. See
    /// [`KafkaLoaderConfiguration::cassandra_ttl`].
    pub cassandra_ttl: Duration,

    /// The largest encoded payload the Cassandra tier stores. See
    /// [`KafkaLoaderConfiguration::cassandra_max_bytes`].
    pub cassandra_max_bytes: usize,

    /// Timeout for seek operations.
    ///
    /// How long to wait for a seek operation to complete before failing.
    pub seek_timeout: Duration,

    /// Number of messages to read sequentially before performing a seek.
    ///
    /// If the next requested offset is within this threshold, we continue
    /// reading and discard intermediate messages rather than performing an
    /// expensive seek operation. This provides significant performance
    /// benefits:
    /// - Kafka seeks: ~10-100ms (network round trips, index lookups)
    /// - Reading 100 messages: ~1-10ms (sequential, already buffered)
    /// - Bandwidth cost: ~10-100KB per 100 messages
    pub discard_threshold: i64,

    /// Span relation for loaded message spans.
    pub message_spans: SpanRelation,

    /// The subsystem this consumer answers for, or `None` when it answers none.
    /// Responding consumer construction gives live and reloaded messages the
    /// same value.
    pub responder: Option<SubsystemName>,
}

impl LoaderConfiguration {
    /// Assembles the internal loader configuration from the consumer-wide
    /// settings.
    ///
    /// The connection and concurrency fields come from
    /// [`ConsumerConfiguration`]; the loader-specific tuning comes from its
    /// [`KafkaLoaderConfiguration`].
    #[must_use]
    pub(crate) fn for_consumer(
        consumer_config: &ConsumerConfiguration,
        responder: Option<&SubsystemName>,
    ) -> Self {
        Self {
            bootstrap_servers: consumer_config.bootstrap_servers.clone(),
            group_id: consumer_config.group_id.clone(),
            rack: consumer_config.rack.clone(),
            connections_max_idle: consumer_config.connections_max_idle,
            max_permits: loader_capacity(consumer_config.max_uncommitted),
            cache_size: consumer_config.loader.cache_size,
            cassandra_ttl: consumer_config.loader.cassandra_ttl,
            cassandra_max_bytes: consumer_config.loader.cassandra_max_bytes,
            seek_timeout: consumer_config.loader.seek_timeout,
            discard_threshold: consumer_config.loader.discard_threshold,
            message_spans: consumer_config.message_spans,
            responder: responder.cloned(),
        }
    }
}

/// User-facing tuning for the Kafka message loader, carried on
/// [`ConsumerConfiguration`].
///
/// Holds only the loader-specific knobs; connection and concurrency settings
/// are shared with the primary consumer and read from
/// [`ConsumerConfiguration`] directly when the loader is assembled. Built from
/// the environment like every other configuration — no hand-written literal on
/// any production path.
#[derive(Builder, Clone, Debug, Validate)]
#[builder(build_fn(private, name = "build_internal"))]
pub struct KafkaLoaderConfiguration {
    /// Maximum number of decoded records in the memory tier.
    ///
    /// The tier uses S3-FIFO eviction, which quickly evicts "one-hit wonders"
    /// while keeping frequently accessed items.
    ///
    /// Environment variable: `PROSODY_LOADER_CACHE_SIZE`
    /// Default: 1,024 entries
    #[builder(
        default = "from_env_with_fallback(\"PROSODY_LOADER_CACHE_SIZE\", 1_024)?",
        setter(into)
    )]
    #[validate(range(min = 1_usize))]
    pub cache_size: usize,

    /// How long the Cassandra tier keeps a record. Each deferral writes the
    /// record again, so a message that stays deferred stays cached. Must be at
    /// least 1 minute and must not exceed Cassandra's maximum TTL.
    ///
    /// Environment variable: `PROSODY_LOADER_CASSANDRA_TTL`
    /// Default: 7 days
    #[builder(
        default = "from_duration_env_with_fallback(\"PROSODY_LOADER_CASSANDRA_TTL\", \
                   Duration::from_hours(7 * 24))?",
        setter(into)
    )]
    #[validate(custom(function = "validate_ttl"))]
    pub cassandra_ttl: Duration,

    /// The largest encoded payload the Cassandra tier stores. A larger record
    /// stays in the memory tier only. Cassandra rejects a mutation larger than
    /// half its commit log segment, so the 8 MiB maximum fits a 16 MiB segment.
    ///
    /// Environment variable: `PROSODY_LOADER_CASSANDRA_MAX_BYTES`
    /// Default: 1,048,576 (1 MiB)
    #[builder(
        default = "from_env_with_fallback(\"PROSODY_LOADER_CASSANDRA_MAX_BYTES\", 1_048_576)?",
        setter(into)
    )]
    #[validate(range(min = 1_usize, max = 8_388_608_usize))]
    pub cassandra_max_bytes: usize,

    /// Timeout for Kafka seek operations.
    ///
    /// Environment variable: `PROSODY_LOADER_SEEK_TIMEOUT`
    /// Default: 30 seconds
    #[builder(
        default = "from_duration_env_with_fallback(\"PROSODY_LOADER_SEEK_TIMEOUT\", \
                   Duration::from_secs(30))?",
        setter(into)
    )]
    pub seek_timeout: Duration,

    /// Number of messages to read sequentially before seeking.
    ///
    /// If the next requested offset is within this threshold, the loader
    /// continues reading and discards intermediate messages rather than
    /// performing an expensive seek.
    ///
    /// Environment variable: `PROSODY_LOADER_DISCARD_THRESHOLD`
    /// Default: 100
    #[builder(
        default = "from_env_with_fallback(\"PROSODY_LOADER_DISCARD_THRESHOLD\", 100)?",
        setter(into)
    )]
    #[validate(range(min = 0_i64))]
    pub discard_threshold: i64,
}

impl KafkaLoaderConfiguration {
    /// Creates a new configuration builder.
    #[must_use]
    pub fn builder() -> super::KafkaLoaderConfigurationBuilder {
        KafkaLoaderConfigurationBuilder::default()
    }
}

impl KafkaLoaderConfigurationBuilder {
    /// Builds the configuration and validates it.
    ///
    /// # Errors
    ///
    /// Returns an error if a field is missing or a validation constraint is
    /// violated.
    pub fn build(&self) -> Result<KafkaLoaderConfiguration, KafkaLoaderConfigError> {
        let config = self.build_internal()?;
        config.validate()?;
        Ok(config)
    }
}

/// Error building or validating a [`KafkaLoaderConfiguration`].
#[derive(Debug, Error)]
pub enum KafkaLoaderConfigError {
    /// A required field was missing during building.
    #[error("loader configuration build error: {0:#}")]
    Build(#[from] KafkaLoaderConfigurationBuilderError),

    /// A validation constraint was violated.
    #[error("loader configuration validation error: {0:#}")]
    Validation(#[from] validator::ValidationErrors),
}
