//! Configuration for different operational modes of the Prosody client.
//!
//! This module defines the `ModeConfiguration` enum to encapsulate
//! configuration settings for Pipeline and Low-Latency modes, along with
//! methods for building and accessing configuration details. It also includes a
//! custom error type for handling configuration-related errors.

use crate::KafkaCluster;
use crate::KafkaClusterError;
use crate::PeerConfiguration;
use crate::Topic;
use crate::batch::{BatchSettings, MAX_GROUP_CAPACITY};
use crate::cassandra::{CassandraConfiguration, config::CassandraConfigurationBuilderError};
use crate::consumer::ConsumerError;
use crate::consumer::middleware::deduplication::DeduplicationConfigurationBuilder;
use crate::consumer::middleware::deduplication::DeduplicationConfigurationBuilderError;
use crate::consumer::middleware::defer::DeferConfigurationBuilder;
use crate::consumer::middleware::defer::{DeferConfigError, DeferConfiguration};
use crate::consumer::middleware::monopolization::MonopolizationConfigurationBuilder;
use crate::consumer::middleware::monopolization::{
    MonopolizationConfiguration, MonopolizationConfigurationBuilderError,
};
use crate::consumer::middleware::retry::RetryConfigurationBuilder;
use crate::consumer::middleware::retry::{RetryConfiguration, RetryConfigurationBuilderError};
use crate::consumer::middleware::scheduler::SchedulerConfigurationBuilder;
use crate::consumer::middleware::scheduler::{
    SchedulerConfigurationBuilderError, SchedulerInitError,
};
use crate::consumer::middleware::timeout::TimeoutConfigurationBuilder;
use crate::consumer::middleware::timeout::TimeoutConfigurationBuilderError;
use crate::consumer::middleware::topic::FailureTopicConfigurationBuilder;
use crate::consumer::middleware::topic::{
    FailureTopicConfiguration, FailureTopicConfigurationBuilderError,
};
use crate::consumer::startup::Producer;
use crate::consumer::{
    CommonConfiguration, ConsumerConfiguration, ConsumerConfigurationBuilder,
    ConsumerConfigurationBuilderError, KeyedStateConfiguration, startup,
};
use crate::high_level::mode::Mode;
use crate::state::descriptor::{Registered, StateDescriptor};
use crate::state::registry::RegisterStateError;
use crate::telemetry::emitter::TelemetryEmitterConfiguration;
use crate::timers::TimerType;
use strum::EnumCount;
use thiserror::Error;
use validator::Validate;

/// Builder configuration for consumer and middleware components.
///
/// Bundles all consumer-related configuration builders to reduce parameter
/// count in `HighLevelClient::new`. Build a starting set with [`Self::new`].
#[derive(Clone)]
pub struct ConsumerBuilders {
    /// Consumer configuration builder.
    pub consumer: ConsumerConfigurationBuilder,
    /// Retry middleware configuration builder.
    pub retry: RetryConfigurationBuilder,
    /// Failure topic middleware configuration builder.
    pub failure_topic: FailureTopicConfigurationBuilder,
    /// Scheduler middleware configuration builder.
    pub scheduler: SchedulerConfigurationBuilder,
    /// Monopolization middleware configuration builder.
    pub monopolization: MonopolizationConfigurationBuilder,
    /// Defer middleware configuration builder.
    pub defer: DeferConfigurationBuilder,
    /// Deduplication middleware configuration builder.
    pub dedup: DeduplicationConfigurationBuilder,
    /// Timeout middleware configuration builder.
    pub timeout: TimeoutConfigurationBuilder,
    /// Keyed-state configuration (always-on; carries collection
    /// registrations). Mode-independent — every mode threads it through.
    pub keyed_state: KeyedStateConfiguration,
    /// Peer configuration.
    pub peer: PeerConfiguration,
    /// Telemetry emitter configuration.
    pub emitter: TelemetryEmitterConfiguration,
}

impl ConsumerBuilders {
    /// Creates every builder at its default.
    ///
    /// Construction reads keyed-state and peer environment overrides. An
    /// invalid override returns an error instead of a default. Therefore, this
    /// type has no `Default` implementation.
    ///
    /// # Errors
    ///
    /// Returns [`ConsumerError`] when a `PROSODY_STATE_*` or `PROSODY_PEER_*`
    /// override cannot be parsed.
    pub fn new() -> Result<Self, ConsumerError> {
        Ok(Self {
            consumer: ConsumerConfigurationBuilder::default(),
            retry: RetryConfigurationBuilder::default(),
            failure_topic: FailureTopicConfigurationBuilder::default(),
            scheduler: SchedulerConfigurationBuilder::default(),
            monopolization: MonopolizationConfigurationBuilder::default(),
            defer: DeferConfigurationBuilder::default(),
            dedup: DeduplicationConfigurationBuilder::default(),
            timeout: TimeoutConfigurationBuilder::default(),
            keyed_state: KeyedStateConfiguration::builder().build()?,
            peer: PeerConfiguration::builder().build()?,
            emitter: TelemetryEmitterConfiguration::default(),
        })
    }
}

/// Parameters for building a mode configuration.
pub(crate) struct ModeConfigurationBuildParams<'a> {
    pub kafka: &'a KafkaCluster,
    /// The operational mode.
    pub mode: Mode,
    /// Bundled consumer and middleware configuration builders.
    pub consumer_builders: &'a ConsumerBuilders,
}

/// Configuration for timer storage backends.
#[derive(Clone, Debug)]
pub enum TriggerStoreConfiguration {
    /// In-memory storage for testing and mock mode.
    InMemory,
    /// Cassandra-based persistent storage.
    Cassandra(CassandraConfiguration),
}

impl TriggerStoreConfiguration {
    /// Reject a live store with mock Kafka before a consumer opens the store.
    pub(crate) fn cassandra(
        &self,
        kafka: &KafkaCluster,
    ) -> Result<Option<&CassandraConfiguration>, KafkaClusterError> {
        match self {
            Self::InMemory => Ok(None),
            Self::Cassandra(_) if kafka.is_mock() => Err(KafkaClusterError::MockWithCassandra),
            Self::Cassandra(config) => Ok(Some(config)),
        }
    }
}

/// Configuration for different operational modes of the Prosody client.
#[derive(Clone, Debug)]
pub enum ModeConfiguration {
    /// Configuration for Pipeline mode.
    Pipeline {
        /// The consumer configuration.
        consumer: ConsumerConfiguration,
        /// The retry configuration.
        retry: RetryConfiguration,
        /// Monopolization detection configuration.
        monopolization: MonopolizationConfiguration,
        /// Defer middleware configuration.
        defer: DeferConfiguration,
        /// Common configuration (scheduler, timeout, dedup, keyed state).
        common: CommonConfiguration,
    },
    /// Configuration for Low-Latency mode.
    LowLatency {
        /// The consumer configuration.
        consumer: ConsumerConfiguration,
        /// The retry configuration.
        retry: RetryConfiguration,
        /// The failure topic configuration.
        failure_topic: FailureTopicConfiguration,
        /// Common configuration (scheduler, timeout, dedup, keyed state).
        common: CommonConfiguration,
    },
    /// Configuration for Best-Effort mode.
    BestEffort {
        /// The consumer configuration.
        consumer: ConsumerConfiguration,
        /// Common configuration (scheduler, timeout, dedup, keyed state).
        common: CommonConfiguration,
    },
}

impl ModeConfiguration {
    /// Builds a `ModeConfiguration` from the bundled configuration builders.
    pub(crate) fn build(
        params: &ModeConfigurationBuildParams,
    ) -> Result<Self, ModeConfigurationError> {
        let builders = params.consumer_builders;
        let consumer = builders.consumer.build(params.kafka)?;
        let retry = builders.retry.build()?;
        let scheduler = builders.scheduler.build()?;
        let timeout = builders.timeout.build()?;
        // Every mode uses the common dedup configuration.
        let dedup = builders.dedup.build()?;

        // Build the common configuration shared by every mode. Keyed state is
        // mode-independent (it carries the registrations), so it lives here
        // rather than in a per-mode struct.
        let common = CommonConfiguration {
            scheduler,
            timeout,
            dedup,
            keyed_state: builders.keyed_state.clone(),
        };

        Ok(match params.mode {
            Mode::Pipeline => {
                let monopolization = builders.monopolization.build()?;
                let defer = builders.defer.clone().build()?;
                Self::Pipeline {
                    consumer,
                    retry,
                    monopolization,
                    defer,
                    common,
                }
            }
            Mode::LowLatency => {
                let failure_topic = builders.failure_topic.build()?;
                Self::LowLatency {
                    consumer,
                    retry,
                    failure_topic,
                    common,
                }
            }
            Mode::BestEffort => Self::BestEffort { consumer, common },
        })
    }

    /// Returns topics mentioned in the configuration.
    #[must_use]
    pub(crate) fn configured_topics(&self) -> Vec<Topic> {
        match self {
            Self::Pipeline { consumer, .. } | Self::BestEffort { consumer, .. } => {
                subscription(consumer).collect()
            }
            Self::LowLatency {
                consumer,
                failure_topic,
                ..
            } => {
                let mut topics = Vec::with_capacity(consumer.subscribed_topics.len() + 1);
                topics.extend(subscription(consumer));
                topics.push(failure_topic.failure_topic.as_str().into());
                topics
            }
        }
    }

    /// Returns the mode of the configuration.
    #[must_use]
    pub fn mode(&self) -> Mode {
        match self {
            ModeConfiguration::Pipeline { .. } => Mode::Pipeline,
            ModeConfiguration::LowLatency { .. } => Mode::LowLatency,
            ModeConfiguration::BestEffort { .. } => Mode::BestEffort,
        }
    }

    /// Returns a reference to the consumer configuration.
    #[must_use]
    pub fn consumer_config(&self) -> &ConsumerConfiguration {
        match self {
            Self::Pipeline { consumer, .. }
            | Self::LowLatency { consumer, .. }
            | Self::BestEffort { consumer, .. } => consumer,
        }
    }

    /// Registers `descriptor`'s collection with this configuration, returning
    /// the [`Registered`] capability handle.
    ///
    /// Forwarded by `HighLevelClient::register` while the consumer is
    /// `Configured`; the moved configuration is rebuilt into the running
    /// consumer's registry on `subscribe`.
    pub(crate) fn register<D>(&mut self, descriptor: D) -> Result<Registered<D>, RegisterStateError>
    where
        D: StateDescriptor,
    {
        match self {
            Self::Pipeline { common, .. }
            | Self::LowLatency { common, .. }
            | Self::BestEffort { common, .. } => common.keyed_state.try_register(descriptor),
        }
    }

    /// The batch settings of the subscription.
    ///
    /// Each in-flight event holds one row. The consumer holds at most its
    /// resolved `max_uncommitted` messages, and the same count of timers of
    /// each type.
    ///
    /// `capacity` is the group capacity: the smallest of
    /// [`MAX_GROUP_CAPACITY`], half the concurrency, and half of
    /// `max_uncommitted`. So half of the concurrency stays for other work. A
    /// run member keeps one `max_uncommitted` permit for each message. So half
    /// of `max_uncommitted` stays free only when no member is a run.
    ///
    /// # Errors
    ///
    /// [`ConsumerError::Configuration`] when the scheduler settings are out of
    /// range, or [`ConsumerError::Startup`] when the configuration breaks a
    /// startup rule.
    pub(crate) fn batch_settings(&self) -> Result<BatchSettings, ConsumerError> {
        let consumer = self.consumer_config();
        let (Self::Pipeline { common, .. }
        | Self::LowLatency { common, .. }
        | Self::BestEffort { common, .. }) = self;
        common.scheduler.validate()?;
        // A high-level client always has a transactional producer.
        let producer = Producer::Present(self.mode());
        let (flush_budget, max_uncommitted) = startup::check(consumer, common, producer)?;
        let max_uncommitted = max_uncommitted.get();
        Ok(BatchSettings {
            rows: max_uncommitted.saturating_mul(1 + TimerType::COUNT),
            flush_budget,
            capacity: (max_uncommitted / 2)
                .min(common.scheduler.max_concurrency / 2)
                .min(MAX_GROUP_CAPACITY),
            mock: consumer.kafka.is_mock(),
        })
    }
}

/// Errors that can occur during mode configuration operations.
#[derive(Debug, Error)]
pub enum ModeConfigurationError {
    /// Error when the consumer configuration is invalid.
    #[error("invalid consumer configuration: {0:#}")]
    Consumer(#[from] ConsumerConfigurationBuilderError),

    /// Error when the retry configuration is invalid.
    #[error("invalid retry configuration: {0:#}")]
    Retry(#[from] RetryConfigurationBuilderError),

    /// Error when the failure topic configuration is invalid.
    #[error("invalid failure topic configuration: {0:#}")]
    FailureTopic(#[from] FailureTopicConfigurationBuilderError),

    /// Error when the scheduler configuration builder fails.
    #[error("invalid scheduler configuration: {0:#}")]
    SchedulerConfigurationBuilder(#[from] SchedulerConfigurationBuilderError),

    /// Error when the scheduler initialization fails.
    #[error("scheduler initialization failed: {0:#}")]
    Scheduler(#[from] SchedulerInitError),

    /// Error when the monopolization configuration builder fails.
    #[error("invalid monopolization configuration: {0:#}")]
    MonopolizationConfigurationBuilder(#[from] MonopolizationConfigurationBuilderError),

    /// Error when the defer configuration builder fails.
    #[error("invalid defer configuration: {0:#}")]
    DeferConfiguration(#[from] DeferConfigError),

    /// Error when the deduplication configuration builder fails.
    #[error("invalid deduplication configuration: {0:#}")]
    DeduplicationConfiguration(#[from] DeduplicationConfigurationBuilderError),

    /// Error when the timeout configuration builder fails.
    #[error("invalid timeout configuration: {0:#}")]
    TimeoutConfigurationBuilder(#[from] TimeoutConfigurationBuilderError),

    /// Cassandra backend configuration is invalid.
    #[error("invalid cassandra configuration: {0:#}")]
    Cassandra(#[from] CassandraConfigurationBuilderError),
}

/// Creates an iterator over the subscribed topics in a consumer configuration.
fn subscription(consumer: &ConsumerConfiguration) -> impl Iterator<Item = Topic> + '_ {
    consumer
        .subscribed_topics
        .iter()
        .map(AsRef::as_ref)
        .map(Topic::from)
}
