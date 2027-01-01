//! Keyed-state wiring: the inputs every mode derives once, and the per-backend
//! state providers built from them.

use crate::cassandra::Ttl;
use crate::consumer::TransactionalProducer;
use crate::consumer::config::ConsumerConfiguration;
use crate::consumer::error::{ConsumerError, KeyedStateInitError, RoutingError};
use crate::consumer::middleware::deduplication::{
    CassandraDeduplicationStoreProvider, MemoryDeduplicationStoreProvider,
};
use crate::consumer::startup::MaxUncommitted;
use crate::consumer::storage::{SegmentRows, StoreCreationError};
use crate::error::ClassifyError;
use crate::kafka::{LogContext, base_config};
use crate::loader::{KafkaFetcher, KafkaLoader, LoaderConfiguration, MemoryLoader};
use crate::query::Subscriptions;
use crate::state::cassandra::CassandraPublicationStore;
use crate::state::config::KeyedStateConfiguration;
use crate::state::fjall::{FjallClient, OwnedPartitions};
use crate::state::manager::StateManagerProvider;
use crate::state::memory::{MemoryCells, MemoryDescriptorIdentityStore, MemoryPublicationStore};
use crate::state::production::{
    CassandraStateBackendFactory, ClientSends, MemoryStateBackendFactory, SendInputs,
};
use crate::state::publisher::Routes;
use crate::state::registry::CollectionDefRegistry;
use crate::state_reader::PartitionCount;
use crate::timers::duration::CompactDuration;
use crate::{Codec, ConsumerGroup, EventIdentity, EventType, METADATA_TIMEOUT, Topic};
use rdkafka::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::error::RDKafkaErrorCode;
use rdkafka::metadata::Metadata;
use std::sync::Arc;
use tokio::task::spawn_blocking;

pub(crate) type MemoryStateProvider<C, D> = StateManagerProvider<
    MemoryStateBackendFactory<MemoryDeduplicationStoreProvider, C, D>,
    MemoryLoader<<C as Codec>::Payload>,
>;

pub(crate) type CassandraStateProvider<C> = StateManagerProvider<
    CassandraStateBackendFactory<CassandraDeduplicationStoreProvider, C>,
    KafkaLoader<C>,
>;

/// Keyed-state wiring inputs shared by every mode.
pub(crate) struct KeyedStateInputs {
    pub(in crate::consumer) queries: Option<Subscriptions>,
    config: KeyedStateConfiguration,
    group: ConsumerGroup,
    pub(in crate::consumer) version: Arc<str>,
    /// Set by the rebalance callback and read by the local cache.
    pub(in crate::consumer) owned: OwnedPartitions,
    registry: Arc<CollectionDefRegistry>,
    topics: Vec<Topic>,
    /// The base configuration of the client that fetches partition counts.
    pub(super) kafka: ClientConfig,
    mock: bool,
    /// The deduplication TTL, which is also the TTL of the commit evidence.
    dedup_ttl: CompactDuration,
    /// The inputs of the transactional sends of the client.
    sends: SendInputs,
    loader: LoaderConfiguration,
}

impl KeyedStateInputs {
    /// Validates the registrations and derives the shared inputs. The dedup
    /// version doubles as the recovery oracle's hash version, so both
    /// middlewares read it from one source.
    pub(in crate::consumer) fn new(
        config: KeyedStateConfiguration,
        consumer_config: &ConsumerConfiguration,
        dedup_version: &str,
        dedup_ttl: Ttl,
    ) -> Result<Self, ConsumerError> {
        // Fail before backend I/O instead of waiting for the first rebalance.
        CompactDuration::try_from(consumer_config.slab_size)
            .map_err(ConsumerError::InvalidSlabSize)?;
        let registry = Arc::new(config.build_registry().map_err(KeyedStateInitError::from)?);
        let subscribed = &consumer_config.subscribed_topics;
        if registry.has_published()
            && let Some(pattern) = subscribed.iter().find(|name| name.starts_with('^'))
        {
            return Err(KeyedStateInitError::from(RoutingError::Pattern(pattern.clone())).into());
        }
        let topics = subscribed
            .iter()
            .map(|topic| Topic::from(topic.as_str()))
            .collect();
        Ok(Self {
            queries: None,
            config,
            group: Arc::from(consumer_config.group_id.as_str()),
            version: Arc::from(dedup_version),
            owned: OwnedPartitions::default(),
            registry,
            topics,
            kafka: base_config(
                consumer_config.kafka.bootstrap_servers().join(","),
                consumer_config.connections_max_idle,
            ),
            mock: consumer_config.kafka.is_mock(),
            dedup_ttl: CompactDuration::from(dedup_ttl),
            sends: SendInputs::new(consumer_config)?,
            loader: LoaderConfiguration::for_consumer(
                consumer_config,
                MaxUncommitted::without_scheduler(consumer_config),
                None,
            ),
        })
    }

    /// Gives the transactional sends of the client its producer.
    pub(in crate::consumer) fn with_producer(&mut self, producer: TransactionalProducer) {
        self.sends.with_producer(producer);
    }

    /// The transactional sends of the client. Their decision rows live in
    /// the store that [`SegmentRows`] pairs with `triggers`.
    pub(in crate::consumer) async fn sends<C: Codec, P: SegmentRows>(
        &self,
        triggers: &P,
        loader: KafkaFetcher<C>,
    ) -> Result<ClientSends<C, P::Rows>, ConsumerError> {
        let (version, registry, group) = (
            self.version.clone(),
            self.registry.clone(),
            self.group.clone(),
        );
        Ok(ClientSends::new(
            &self.sends,
            loader,
            triggers.rows().await?,
            version,
            registry,
            group,
        )?)
    }

    /// Builds the per-partition keyed-state provider over a branch's
    /// backend and loader. The partition loop acquires one state manager
    /// per assignment from it; the pending-index scanner travels inside
    /// the backend the factory mints.
    pub(in crate::consumer) fn provider<B, L>(
        &self,
        backend: B,
        loader: L,
    ) -> StateManagerProvider<B, L> {
        StateManagerProvider::new(
            backend,
            loader,
            self.registry.clone(),
            self.group.clone(),
            self.dedup_ttl,
        )
    }

    /// Opens the local keyed-state cache that a Cassandra backend reads
    /// through.
    ///
    /// # Errors
    ///
    /// [`KeyedStateInitError::Cache`] when the cache cannot be opened.
    pub(in crate::consumer) async fn open_cache(&self) -> Result<FjallClient, ConsumerError> {
        let opened = FjallClient::open(&self.config, self.owned.clone()).await;
        opened.map_err(|error| {
            KeyedStateInitError::Cache {
                message: format!("{error:#}"),
                category: error.classify_error(),
            }
            .into()
        })
    }

    /// The routes for a Cassandra arm. A consumer with a published collection
    /// reads the partition count of each subscribed topic from broker
    /// metadata. This call fetches it once. Otherwise this call fetches
    /// nothing.
    ///
    /// # Errors
    ///
    /// [`ConsumerError`] when the fetch fails, or when the metadata cannot
    /// supply a partition count for every subscribed topic.
    pub(in crate::consumer) async fn cassandra_routes(
        &self,
        store: CassandraPublicationStore,
    ) -> Result<Routes<CassandraPublicationStore>, ConsumerError> {
        // Only published collections need counts.
        let counts = if self.registry.has_published() {
            fetch_counts(self.kafka.clone(), self.topics.clone()).await?
        } else {
            Vec::new()
        };
        Ok(self.routes(store, counts))
    }

    /// The routes for mock-mode memory storage. Every topic gets the mock
    /// cluster's partition count. A live Kafka consumer using in-memory
    /// storage cannot publish, because that count is not the real one.
    pub(in crate::consumer) fn memory_routes(
        &self,
        store: MemoryPublicationStore,
    ) -> Result<Routes<MemoryPublicationStore>, ConsumerError> {
        if self.registry.has_published() && !self.mock {
            return Err(KeyedStateInitError::PublishedMemoryStorage.into());
        }
        let counts = self
            .topics
            .iter()
            .map(|&topic| (topic, PartitionCount::MOCK));
        Ok(self.routes(store, counts))
    }

    /// The routes under the configured subsystem. A consumer without a
    /// subsystem publishes nothing. The low-level
    /// [`ProsodyConsumer::new`](crate::consumer::ProsodyConsumer::new)
    /// constructor never calls this: it rejects registrations.
    fn routes<S>(
        &self,
        store: S,
        counts: impl IntoIterator<Item = (Topic, PartitionCount)>,
    ) -> Routes<S> {
        match &self.config.subsystem {
            Some(subsystem) => Routes::new(store, subsystem.clone(), self.group.clone(), counts),
            None => Routes::Unpublished,
        }
    }
}

/// Builds the keyed-state provider for an in-memory backend (and the stateless
/// Cassandra path): the in-memory durable store, backend factory,
/// and the caller's in-memory message loader, wrapped in the partition state
/// provider. The pipeline also hands this loader to message defer. Other arms
/// take their concrete bundle's loader.
/// The decision rows live in the store of `triggers`.
pub(in crate::consumer) async fn memory_state_provider<C: Codec, P: SegmentRows>(
    keyed_state: &KeyedStateInputs,
    dedup_provider: MemoryDeduplicationStoreProvider,
    cells: MemoryCells,
    identities: MemoryDescriptorIdentityStore,
    loader: MemoryLoader<C::Payload>,
    routes: Routes<MemoryPublicationStore>,
    triggers: &P,
) -> Result<MemoryStateProvider<C, P::Rows>, ConsumerError>
where
    C::Payload: EventType + Clone + EventIdentity + Send + Sync + 'static,
{
    // `cells` and `identities` come from the shared bundle. A reader built from
    // the same bundle observes this consumer's committed writes.
    let kafka =
        KafkaFetcher::standalone(keyed_state.loader.clone()).map_err(StoreCreationError::from)?;
    let sends = keyed_state.sends(triggers, kafka).await?;
    let backend = MemoryStateBackendFactory::new(cells, identities, dedup_provider, routes, sends);
    Ok(keyed_state.provider(backend, loader))
}

/// Look up the concrete topic after a pattern subscription gets an assignment.
pub(crate) async fn query_count(
    kafka: Arc<ClientConfig>,
    topic: Topic,
) -> Result<PartitionCount, ConsumerError> {
    spawn_blocking(move || {
        let client: BaseConsumer<LogContext> = kafka.create_with_context(LogContext)?;
        let metadata = client.fetch_metadata(Some(topic.as_ref()), METADATA_TIMEOUT)?;
        Ok(partition_count(&metadata, topic.as_ref()).map_err(KeyedStateInitError::from)?)
    })
    .await
    .map_err(ConsumerError::StartupTask)?
}

/// Reads every topic's partition count from broker metadata.
///
/// Partition counts never change, because a Prosody deployment never increases
/// them. So this call runs once, at construction, and every routing row is
/// final. Do not take counts from librdkafka statistics. A statistics report
/// lists only the topics that this client held.
///
/// A short-lived client fetches the metadata. It has no group id, so it never
/// joins the consumer group, and its drop does not wait for a group leave.
async fn fetch_counts(
    kafka: ClientConfig,
    topics: Vec<Topic>,
) -> Result<Vec<(Topic, PartitionCount)>, ConsumerError> {
    spawn_blocking(move || {
        let client: BaseConsumer<LogContext> = kafka.create_with_context(LogContext)?;
        let metadata = client.fetch_metadata(None, METADATA_TIMEOUT)?;
        let counts = topics
            .into_iter()
            .map(|topic| Ok((topic, partition_count(&metadata, topic.as_ref())?)))
            .collect::<Result<_, RoutingError>>()
            .map_err(KeyedStateInitError::from)?;
        Ok(counts)
    })
    .await
    .map_err(ConsumerError::StartupTask)?
}

/// The partition count that broker metadata reports for `topic`: the number
/// of partitions it lists. A partition without a leader still counts, because
/// the broker lists it.
fn partition_count(metadata: &Metadata, topic: &str) -> Result<PartitionCount, RoutingError> {
    let broker = |code| RoutingError::Broker(topic.to_owned(), code);
    let entry = metadata
        .topics()
        .iter()
        .find(|entry| entry.name() == topic)
        .ok_or_else(|| broker(RDKafkaErrorCode::UnknownTopicOrPartition))?;
    if let Some(code) = entry.error() {
        return Err(broker(code.into()));
    }
    let invalid = || RoutingError::Invalid(topic.to_owned());
    let count = i32::try_from(entry.partitions().len()).map_err(|_| invalid())?;
    PartitionCount::try_from(count).map_err(|_| invalid())
}

#[cfg(test)]
mod tests;
