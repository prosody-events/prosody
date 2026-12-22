//! Concrete high-level client construction.

use super::{
    CassandraClientBackend, CassandraHighLevelClient, ConsumerBuilders, ConsumerState,
    HighLevelClient, HighLevelClientError, MemoryClientBackend, MemoryHighLevelClient,
    MessageCodec, MessageCodecError, Mode,
};
use crate::cassandra::CassandraStore;
use crate::cassandra::config::CassandraConfiguration;
use crate::consumer::ConsumerError;
use crate::high_level::config::ModeConfigurationBuildParams;
use crate::high_level::ignored::log_ignored;
use crate::high_level::topics::missing_topics;
use crate::peer::Router;
use crate::producer::{ProducerConfigurationBuilder, ProsodyProducer};
use crate::propagator::new_propagator;
use crate::state_reader::StateReaderError;
use crate::telemetry::{Telemetry, spawn_telemetry_emitter};
use std::sync::Arc;
use tokio::sync::{Mutex, OnceCell};

async fn new_with_backend<T, B>(
    backend: B,
    mock: bool,
    mode: Mode,
    producer_builder: &mut ProducerConfigurationBuilder,
    consumer_builders: &ConsumerBuilders,
) -> Result<HighLevelClient<T, B>, HighLevelClientError<MessageCodecError<T>>>
where
    T: super::ClientHandler,
    T::Payload: crate::EventIdentity,
    B: super::ClientBackend<MessageCodec<T>>,
{
    log_ignored(mode, consumer_builders, producer_builder);
    producer_builder.mock(mock);
    let mut consumer_builders = consumer_builders.clone();
    consumer_builders.consumer.mock(mock);

    if let (None, Some(group_id)) = (
        producer_builder.configured_source_system(),
        consumer_builders.consumer.configured_consumer_group(),
    ) {
        producer_builder.source_system(group_id);
    }

    let producer_config = producer_builder.build()?;
    let consumer_state = ConsumerState::build(&ModeConfigurationBuildParams {
        mode,
        consumer_builders: &consumer_builders,
    });
    if !mock
        && let ConsumerState::Configured { config } = &consumer_state
        && config.consumer_config().bootstrap_servers != producer_config.bootstrap_servers
    {
        return Err(ConsumerError::KafkaCluster.into());
    }
    let telemetry = Telemetry::new();
    let producer: ProsodyProducer<MessageCodec<T>> = match mode {
        Mode::Pipeline => {
            ProsodyProducer::pipeline_producer(producer_config.clone(), telemetry.sender())
        }
        Mode::LowLatency => {
            ProsodyProducer::low_latency_producer(producer_config.clone(), telemetry.sender())
        }
        Mode::BestEffort => {
            ProsodyProducer::best_effort_producer(producer_config.clone(), telemetry.sender())
        }
    }?;

    spawn_telemetry_emitter(
        &consumer_builders.emitter,
        &producer_config.bootstrap_servers,
        producer_config.connections_max_idle,
        &telemetry,
        producer_config.mock,
    )?;

    let reader_config = match &consumer_state {
        ConsumerState::Configured { config } => {
            Some(super::deps::ReaderConfiguration::from_mode(config))
        }
        ConsumerState::Unconfigured
        | ConsumerState::ConfigurationFailed(_)
        | ConsumerState::Running { .. } => None,
    };
    if !producer_config.mock
        && let ConsumerState::Configured { config, .. } = &consumer_state
    {
        let missing = missing_topics(&producer, config.configured_topics())?;
        if !missing.is_empty() {
            return Err(HighLevelClientError::TopicsNotFound(missing));
        }
    }

    let peer = &consumer_builders.peer;
    let router = backend.build_router(peer).await?;
    let requester = router.producer().requester(producer.clone());

    Ok(HighLevelClient {
        producer,
        producer_config,
        consumer: Mutex::new(consumer_state),
        reader: OnceCell::new(),
        reader_config,
        backend,
        requester,
        subsystem: consumer_builders.keyed_state.subsystem.clone(),
        router,
        propagator: Arc::new(new_propagator()),
        telemetry,
    })
}

impl<T> MemoryHighLevelClient<T>
where
    T: super::ClientHandler,
    T::Payload: crate::EventIdentity + Clone,
{
    /// Creates a fully in-memory client.
    ///
    /// The producer and consumer use mock Kafka. No Cassandra configuration is
    /// required.
    ///
    /// # Errors
    ///
    /// Returns an error when configuration or producer initialization fails.
    pub async fn new(
        mode: Mode,
        producer: &mut ProducerConfigurationBuilder,
        consumers: &ConsumerBuilders,
    ) -> Result<Self, HighLevelClientError<MessageCodecError<T>>> {
        new_with_backend(MemoryClientBackend::new(), true, mode, producer, consumers).await
    }
}

impl<T> CassandraHighLevelClient<T>
where
    T: super::ClientHandler,
    T::Payload: crate::EventIdentity + Clone,
{
    /// Creates a client backed by Cassandra and Kafka.
    ///
    /// # Errors
    ///
    /// Returns an error when configuration or producer initialization fails.
    pub async fn new(
        cassandra: CassandraConfiguration,
        mode: Mode,
        producer: &mut ProducerConfigurationBuilder,
        consumers: &ConsumerBuilders,
    ) -> Result<Self, HighLevelClientError<MessageCodecError<T>>> {
        let store = CassandraStore::new(&cassandra)
            .await
            .map_err(|error| StateReaderError::store(&error))?;
        new_with_backend(
            CassandraClientBackend::new(store),
            false,
            mode,
            producer,
            consumers,
        )
        .await
    }
}
