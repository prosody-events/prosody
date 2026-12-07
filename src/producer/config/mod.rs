//! The producer configuration and the librdkafka settings derived from it.

use derive_builder::Builder;
use rdkafka::ClientConfig;
use std::env::var;
use std::num::NonZeroUsize;
use std::time::Duration;
use validator::Validate;
use whoami::hostname;

use crate::kafka::{base_config, validate_connections_max_idle};
use crate::mock_cluster_bootstrap;
use crate::util::{
    DEFAULT_IDEMPOTENCE_CACHE_SIZE, from_env, from_env_with_fallback, from_option_duration_env,
    from_option_duration_env_with_fallback, from_vec_env, validate_non_zero,
};

#[cfg(test)]
mod tests;

/// Environment variable name for the source system identifier.
const PROSODY_SOURCE_SYSTEM: &str = "PROSODY_SOURCE_SYSTEM";

/// Configuration for the Kafka producer.
///
/// This struct holds all the necessary configuration options for creating a
/// Kafka producer. It uses the Builder pattern for flexible initialization and
/// supports loading values from environment variables.
#[derive(Builder, Clone, Debug, Validate)]
#[builder(field(vis = "pub(crate)"))]
pub struct ProducerConfiguration {
    /// List of Kafka bootstrap servers.
    ///
    /// Environment variable: `PROSODY_BOOTSTRAP_SERVERS`
    /// Default: None (must be specified)
    #[builder(default = "from_vec_env(\"PROSODY_BOOTSTRAP_SERVERS\")?", setter(into))]
    #[validate(length(min = 1_u64))]
    pub bootstrap_servers: Vec<String>,

    /// Close a broker connection after this long without traffic.
    ///
    /// Environment variable: `PROSODY_KAFKA_CONNECTIONS_MAX_IDLE`
    /// Default: None
    ///
    /// The telemetry emitter uses the same limit. See
    /// [`ConsumerConfiguration::connections_max_idle`](crate::consumer::ConsumerConfiguration::connections_max_idle).
    #[builder(
        default = "from_option_duration_env(\"PROSODY_KAFKA_CONNECTIONS_MAX_IDLE\")?",
        setter(into)
    )]
    #[validate(custom(function = "validate_connections_max_idle"))]
    pub connections_max_idle: Option<Duration>,

    /// Timeout for send operations.
    ///
    /// Environment variable: `PROSODY_SEND_TIMEOUT`
    /// Default: 1 second
    ///
    /// If set to `None`, the sender will retry indefinitely. A set value must
    /// be above zero. Pipeline mode always sends without a time limit and
    /// ignores this value.
    #[builder(
        default = "from_option_duration_env_with_fallback(\"PROSODY_SEND_TIMEOUT\", \
                   Duration::from_secs(1))?",
        setter(into)
    )]
    #[validate(custom(
        function = "validate_non_zero",
        message = "set PROSODY_SEND_TIMEOUT above zero"
    ))]
    pub send_timeout: Option<Duration>,

    /// Capacity of the producer idempotence cache, in entries. The cache
    /// remembers the sent event ids of this producer, so a repeated send of
    /// one event is skipped. The capacity cannot be zero, so
    /// `PROSODY_IDEMPOTENCE_CACHE_SIZE=0` fails when the configuration is
    /// built. Consumer deduplication reads the same variable.
    ///
    /// Environment variable: `PROSODY_IDEMPOTENCE_CACHE_SIZE`
    /// Default: 8192
    #[builder(
        default = "from_env_with_fallback(\"PROSODY_IDEMPOTENCE_CACHE_SIZE\", \
                   DEFAULT_IDEMPOTENCE_CACHE_SIZE)?",
        setter(into)
    )]
    pub idempotence_cache_size: NonZeroUsize,

    /// Name of producing system.
    ///
    /// Environment variable: `PROSODY_SOURCE_SYSTEM`
    /// Default: None (must be specified)
    #[builder(default = "from_env(PROSODY_SOURCE_SYSTEM)?", setter(into))]
    #[validate(length(min = 1_u64))]
    pub source_system: String,

    /// Use a mock producer for testing purposes.
    ///
    /// Environment variable: `PROSODY_MOCK`
    /// Default: false
    #[builder(
        default = "from_env_with_fallback(\"PROSODY_MOCK\", false)?",
        setter(into)
    )]
    pub mock: bool,
}

impl ProducerConfigurationBuilder {
    /// Currently configured source system, if any.
    #[must_use]
    pub(crate) fn configured_source_system(&self) -> Option<String> {
        self.source_system
            .clone()
            .or_else(|| var(PROSODY_SOURCE_SYSTEM).ok())
    }
}

impl ProducerConfiguration {
    /// Creates a new `ProducerConfigurationBuilder`.
    #[must_use]
    pub fn builder() -> ProducerConfigurationBuilder {
        ProducerConfigurationBuilder::default()
    }
}

/// The producer's librdkafka configuration: the base settings, the hostname
/// as `client.id`, LZ4 compression, and idempotent delivery.
///
/// # Errors
///
/// Returns an error if the hostname cannot be retrieved.
pub(super) fn client_config(config: &ProducerConfiguration) -> Result<ClientConfig, whoami::Error> {
    let bootstrap = if config.mock {
        mock_cluster_bootstrap()
    } else {
        config.bootstrap_servers.join(",")
    };

    let mut client_config = base_config(bootstrap, config.connections_max_idle);
    client_config
        .set("client.id", hostname()?)
        .set("compression.codec", "lz4")
        .set("enable.idempotence", "true")
        // Set the partitioner explicitly so it matches librdkafka's current
        // default. The reader's `partition_for_key` computes crc32(key) % count.
        // Setting it here keeps produced messages on the same partition even if a
        // future librdkafka release changes its default partitioner.
        .set("partitioner", "consistent_random");
    Ok(client_config)
}
