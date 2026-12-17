//! Provides functionality for administrative operations on Kafka topics.

use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use crate::kafka::{LogContext, base_config, validate_connections_max_idle};
use derive_builder::Builder;
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::error::KafkaError;
use rdkafka::metadata::{Metadata, MetadataPartition};
use rdkafka::{ClientConfig, TopicPartitionList};
use thiserror::Error;
use tokio::task::{JoinError, spawn_blocking};
use tokio::time::sleep;
use validator::Validate;
pub use validator::ValidationErrors;

use crate::util::{from_env, from_option_duration_env, from_option_env, from_vec_env};
use crate::{Offset, Partition, Topic};

/// Configuration for the Kafka admin client.
///
/// This struct holds all the necessary configuration options for creating a
/// Kafka admin client. It uses the Builder pattern for flexible initialization
/// and supports loading values from environment variables.
#[derive(Builder, Clone, Debug, Validate)]
pub struct AdminConfiguration {
    /// List of Kafka bootstrap servers.
    ///
    /// Environment variable: `PROSODY_BOOTSTRAP_SERVERS`
    /// Default: None (must be specified)
    ///
    /// At least one server must be specified.
    #[builder(default = "from_vec_env(\"PROSODY_BOOTSTRAP_SERVERS\")?", setter(into))]
    #[validate(length(min = 1_u64))]
    pub bootstrap_servers: Vec<String>,

    /// Close a broker connection after this long without traffic.
    ///
    /// Environment variable: `PROSODY_KAFKA_CONNECTIONS_MAX_IDLE`
    /// Default: None
    ///
    /// See [`ConsumerConfiguration::connections_max_idle`](crate::consumer::ConsumerConfiguration::connections_max_idle).
    #[builder(
        default = "from_option_duration_env(\"PROSODY_KAFKA_CONNECTIONS_MAX_IDLE\")?",
        setter(into)
    )]
    #[validate(custom(function = "validate_connections_max_idle"))]
    pub connections_max_idle: Option<Duration>,
}

impl AdminConfiguration {
    /// Creates a new `AdminConfigurationBuilder`.
    #[must_use]
    pub fn builder() -> AdminConfigurationBuilder {
        AdminConfigurationBuilder::default()
    }

    /// Creates a basic admin configuration with bootstrap servers. It sets no
    /// idle limit for broker connections.
    ///
    /// # Errors
    ///
    /// Returns a `ValidationErrors` if the bootstrap servers list is invalid.
    pub fn new(bootstrap_servers: Vec<String>) -> Result<Self, ValidationErrors> {
        let config = Self {
            bootstrap_servers,
            connections_max_idle: None,
        };
        config.validate()?;
        Ok(config)
    }
}

/// Configuration for creating Kafka topics.
///
/// This struct holds all the necessary configuration options for creating a
/// Kafka topic. It uses the Builder pattern for flexible initialization and
/// supports loading values from environment variables.
#[derive(Builder, Clone, Debug, Default, Validate)]
pub struct TopicConfiguration {
    /// The name of the topic to create.
    ///
    /// Environment variable: `PROSODY_TOPIC_NAME`
    /// This field is required and must be specified either via builder or
    /// environment variable.
    #[builder(default = "from_env(\"PROSODY_TOPIC_NAME\")?", setter(into))]
    #[validate(length(min = 1_u64))]
    pub name: String,

    /// Number of partitions for the topic.
    ///
    /// Environment variable: `PROSODY_TOPIC_PARTITIONS`
    /// Default: None (uses broker default)
    ///
    /// If None, librdkafka will use -1 to signal broker default.
    #[builder(
        default = "from_option_env(\"PROSODY_TOPIC_PARTITIONS\")?",
        setter(into, strip_option)
    )]
    #[validate(range(min = 1_u16))]
    pub partition_count: Option<u16>,

    /// Replication factor for the topic.
    ///
    /// Environment variable: `PROSODY_TOPIC_REPLICATION_FACTOR`
    /// Default: None (uses broker default)
    ///
    /// If None, librdkafka will use -1 to signal broker default.
    #[builder(
        default = "from_option_env(\"PROSODY_TOPIC_REPLICATION_FACTOR\")?",
        setter(into, strip_option)
    )]
    #[validate(range(min = 1_u16))]
    pub replication_factor: Option<u16>,

    /// Cleanup policy for the topic.
    ///
    /// Environment variable: `PROSODY_TOPIC_CLEANUP_POLICY`
    /// Default: None (uses cluster default)
    ///
    /// Valid values: "delete", "compact", "delete,compact", etc.
    #[builder(
        default = "from_option_env(\"PROSODY_TOPIC_CLEANUP_POLICY\")?",
        setter(into, strip_option)
    )]
    pub cleanup_policy: Option<String>,

    /// Retention time for messages.
    ///
    /// Environment variable: `PROSODY_TOPIC_RETENTION`
    /// Default: None (uses cluster default)
    ///
    /// How long messages are retained before being eligible for deletion.
    /// Can be specified as humantime strings like "1d", "2h 30m", "7days".
    #[builder(
        default = "from_option_duration_env(\"PROSODY_TOPIC_RETENTION\")?",
        setter(into, strip_option)
    )]
    pub retention: Option<Duration>,
}

impl TopicConfiguration {
    /// Creates a new `TopicConfigurationBuilder`.
    #[must_use]
    pub fn builder() -> TopicConfigurationBuilder {
        TopicConfigurationBuilder::default()
    }

    /// Creates a basic topic configuration with just a name.
    ///
    /// # Errors
    ///
    /// Returns a `ValidationErrors` if the topic name is invalid.
    pub fn new<N: Into<String>>(name: N) -> Result<Self, ValidationErrors> {
        let config = Self {
            name: name.into(),
            ..Default::default()
        };
        config.validate()?;
        Ok(config)
    }
}

/// How long `create_topic` will poll for a newly-created topic to become
/// visible through ordinary client metadata.
const TOPIC_READY_TIMEOUT: Duration = Duration::from_secs(10);
/// Per-attempt timeout for each metadata fetch while waiting for readiness.
const TOPIC_READY_POLL_TIMEOUT: Duration = Duration::from_millis(500);
/// Sleep between poll attempts to avoid spinning on fast-failing calls.
const TOPIC_READY_POLL_INTERVAL: Duration = Duration::from_millis(100);

/// A client for performing administrative operations on Kafka topics.
pub struct ProsodyAdminClient {
    client: AdminClient<LogContext>,
    options: AdminOptions,
    /// The base configuration of the short-lived metadata clients.
    kafka: ClientConfig,
}

impl ProsodyAdminClient {
    /// Creates a new `ProsodyAdminClient` with the specified configuration.
    ///
    /// # Errors
    ///
    /// Returns a `ProsodyAdminClientError` if the client creation fails.
    pub fn new(config: &AdminConfiguration) -> Result<ProsodyAdminClient, ProsodyAdminClientError> {
        config.validate()?;

        // Use 30s timeout for admin operations to handle concurrent test
        // execution
        let options = AdminOptions::new().operation_timeout(Some(Duration::from_secs(30)));

        let kafka = client_config(config);
        Ok(Self {
            client: kafka.create_with_context(LogContext)?,
            options,
            kafka,
        })
    }

    /// Returns a cached `ProsodyAdminClient` instance, creating it on first
    /// call.
    ///
    /// This method uses a static cache to avoid creating multiple admin clients
    /// with the same configuration. The first call initializes the client with
    /// the provided configuration; subsequent calls return the same instance.
    ///
    /// # Errors
    ///
    /// Returns a `ProsodyAdminClientError` if the client creation fails.
    ///
    /// # Note
    ///
    /// Only the configuration from the first call is used. Subsequent calls
    /// with different configurations will receive the same cached result.
    /// Both successful and failed initialization results are cached.
    pub fn cached(
        config: &AdminConfiguration,
    ) -> Result<&'static Self, &'static ProsodyAdminClientError> {
        static ADMIN: OnceLock<Result<ProsodyAdminClient, ProsodyAdminClientError>> =
            OnceLock::new();

        ADMIN.get_or_init(|| Self::new(config)).as_ref()
    }

    /// Creates a new Kafka topic with the specified configuration.
    ///
    /// # Errors
    ///
    /// Returns a `ProsodyAdminClientError` if the topic creation fails.
    pub async fn create_topic(
        &self,
        config: &TopicConfiguration,
    ) -> Result<(), ProsodyAdminClientError> {
        // Validate the configuration
        config.validate()?;

        let replication = match config.replication_factor {
            Some(factor) => TopicReplication::Fixed(i32::from(factor)),
            None => TopicReplication::Fixed(-1), // Use broker default per librdkafka docs
        };

        let partition_count = match config.partition_count {
            Some(count) => i32::from(count),
            None => -1_i32, // Use broker default per librdkafka docs
        };

        let mut new_topic = NewTopic::new(&config.name, partition_count, replication);

        // Set cleanup.policy if specified
        if let Some(ref policy) = config.cleanup_policy {
            new_topic = new_topic.set("cleanup.policy", policy);
        }

        // Set retention.ms if specified - need to handle the string lifetime
        // issue
        let retention_str;
        if let Some(retention) = config.retention {
            retention_str = retention.as_millis().to_string();
            new_topic = new_topic.set("retention.ms", &retention_str);
        }

        let results = self
            .client
            .create_topics([&new_topic], &self.options)
            .await?;

        for result in results {
            result.map_err(|(_, code)| KafkaError::AdminOp(code))?;
        }

        self.wait_for_topic_metadata(&config.name, config.partition_count)
            .await
    }

    /// Waits until regular Kafka clients can observe a newly-created topic.
    async fn wait_for_topic_metadata(
        &self,
        name: &str,
        expected_partitions: Option<u16>,
    ) -> Result<(), ProsodyAdminClientError> {
        let consumer: Arc<BaseConsumer<LogContext>> =
            Arc::new(self.kafka.create_with_context(LogContext)?);
        let deadline = Instant::now() + TOPIC_READY_TIMEOUT;
        loop {
            let metadata = spawn_blocking({
                let consumer = Arc::clone(&consumer);
                let name = name.to_owned();
                move || consumer.fetch_metadata(Some(&name), TOPIC_READY_POLL_TIMEOUT)
            })
            .await?;

            if metadata
                .as_ref()
                .is_ok_and(|metadata| topic_metadata_ready(metadata, name, expected_partitions))
            {
                return Ok(());
            }

            if Instant::now() >= deadline {
                return Err(ProsodyAdminClientError::TopicNotReady(name.to_owned()));
            }

            sleep(TOPIC_READY_POLL_INTERVAL).await;
        }
    }

    /// Deletes a Kafka topic.
    ///
    /// # Errors
    ///
    /// Returns a `ProsodyAdminClientError` if the topic deletion fails.
    pub async fn delete_topic(&self, name: &str) -> Result<(), ProsodyAdminClientError> {
        self.client.delete_topics(&[name], &self.options).await?;
        Ok(())
    }

    /// Deletes records from Kafka topics up to the specified offsets.
    ///
    /// # Errors
    ///
    /// Returns a `ProsodyAdminClientError` if the record deletion fails or if
    /// partition offset addition fails.
    ///
    /// # Example
    ///
    /// ```no_run
    /// # use prosody::Topic;
    /// # use prosody::admin::{ProsodyAdminClient, ProsodyAdminClientError};
    /// # async fn example(
    /// #     admin: &ProsodyAdminClient,
    /// #     topic: Topic,
    /// #     topic2: Topic,
    /// # ) -> Result<(), ProsodyAdminClientError> {
    /// admin
    ///     .delete_records([(topic, 0, 100), (topic2, 1, 200)])
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn delete_records<I>(&self, records: I) -> Result<(), ProsodyAdminClientError>
    where
        I: IntoIterator<Item = (Topic, Partition, Offset)>,
    {
        let mut tpl = TopicPartitionList::new();
        for (topic, partition, offset) in records {
            tpl.add_partition_offset(topic.as_ref(), partition, rdkafka::Offset::Offset(offset))?;
        }
        self.client.delete_records(&tpl, &self.options).await?;
        Ok(())
    }
}

/// The admin client's librdkafka configuration: the base settings with the
/// configured idle limit.
fn client_config(config: &AdminConfiguration) -> ClientConfig {
    base_config(
        config.bootstrap_servers.join(","),
        config.connections_max_idle,
    )
}

fn topic_metadata_ready(metadata: &Metadata, name: &str, expected_partitions: Option<u16>) -> bool {
    metadata.topics().iter().any(|topic| {
        topic.name() == name
            && topic.error().is_none()
            && partitions_ready(topic.partitions(), expected_partitions)
    })
}

fn partitions_ready(partitions: &[MetadataPartition], expected_partitions: Option<u16>) -> bool {
    let partition_count_matches = expected_partitions.map_or_else(
        || !partitions.is_empty(),
        |expected| partitions.len() == usize::from(expected),
    );

    partition_count_matches
        && partitions
            .iter()
            .all(|partition| partition.error().is_none())
}

/// Errors that can occur during Prosody admin client operations.
#[derive(Debug, Error)]
pub enum ProsodyAdminClientError {
    /// Indicates a Kafka operation failure.
    #[error("kafka error: {0:#}")]
    Kafka(#[from] KafkaError),

    /// Configuration validation error.
    #[error("configuration validation error: {0:#}")]
    Validation(#[from] ValidationErrors),

    /// Topic was created but did not become visible within the deadline.
    #[error("topic {0:?} was not ready within {TOPIC_READY_TIMEOUT:?} of creation")]
    TopicNotReady(String),

    /// Topic readiness check failed while running on the blocking pool.
    #[error("topic readiness check failed: {0}")]
    TopicReadyCheck(#[from] JoinError),
}

#[cfg(test)]
mod tests;
