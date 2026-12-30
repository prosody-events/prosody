//! Infrastructure shared by standalone readers and their owning consumer.

use crate::cassandra::CassandraStore;
use crate::cassandra::config::CassandraConfiguration;
use crate::codec::Codec;
use crate::consumer::startup::MaxUncommitted;
use crate::consumer::storage::{ComponentsOf, ConsumerStorageBackend, ConsumerStorageInputs};
use crate::consumer::{ConsumerConfiguration, KeyedStateConfiguration};
use crate::consumer::{ConsumerError, KeyedStateInputs};
use crate::heartbeat::HeartbeatRegistry;
use crate::loader::LoaderConfiguration;
use crate::loader::{KafkaLoader, MemoryLoader};
use crate::peer::router::directory::{RegistrationTtl, cassandra::CassandraPeerDirectory};
use crate::peer::router::grpc::state::{Owners, Routes};
use crate::state::cassandra::{
    CassandraCellResources, CassandraDescriptorIdentityStore, CassandraPublicationStore,
    CellQueries, IdentityQueries, PublicationQueries,
};
use crate::state::memory::{MemoryCells, MemoryDescriptorIdentityStore, MemoryPublicationStore};
use crate::state_reader::backend::{
    CassandraReaderBackend, ConsumerReaderBackend, MemoryReaderBackend, ReaderBackend,
    ReaderComponents,
};
use crate::state_reader::cache::ReaderCache;
use crate::state_reader::error::StateReaderError;
use crate::state_reader::publication_cache::PublicationCache;
use educe::Educe;
use std::marker::PhantomData;
use std::num::NonZeroU64;
use std::sync::Arc;
use std::time::Duration;
use tokio::try_join;

#[cfg(test)]
use std::sync::atomic::{AtomicU64, Ordering};

#[cfg(test)]
static NEXT_DEPS_ID: AtomicU64 = AtomicU64::new(0);

#[cfg(test)]
fn next_instance_id() -> u64 {
    NEXT_DEPS_ID.fetch_add(1, Ordering::Relaxed)
}

/// One backend family, cache, and heartbeat registry shared by every reader.
#[derive(Educe)]
#[educe(Clone(bound = ""))]
pub struct StateReaderDependencies<C: Codec, B = MemoryReaderBackend<C>> {
    pub(crate) routes: Option<Arc<Routes>>,
    backend: Arc<B>,
    codec: PhantomData<fn() -> C>,
    cache: ReaderCache,
    publications: PublicationCache,
    heartbeats: HeartbeatRegistry,
    default_read_cache_ttl: Option<Duration>,
    #[cfg(test)]
    instance_id: u64,
}

impl<C> StateReaderDependencies<C, MemoryReaderBackend<C>>
where
    C: Codec,
    C::Payload: Clone,
{
    /// Builds an in-memory reader family.
    #[must_use]
    pub fn memory(
        group_id: String,
        stall_threshold: Duration,
        cells: MemoryCells,
        publications: MemoryPublicationStore,
        identities: MemoryDescriptorIdentityStore,
        loader: MemoryLoader<C::Payload>,
        budget: NonZeroU64,
    ) -> Self {
        Self::build(
            ReaderComponents::new(cells, publications, identities, loader),
            ReaderCache::with_budget(budget.get()),
            HeartbeatRegistry::new(group_id, stall_threshold),
        )
    }
}

impl<C> StateReaderDependencies<C, CassandraReaderBackend<C, ()>>
where
    C: Codec,
{
    /// Builds Cassandra reader dependencies over a [`CassandraReaderBackend`]
    /// without a loader. Use [`StateReaderDependencies::cassandra_with_loader`]
    /// to read Kafka message references.
    ///
    /// # Errors
    ///
    /// Returns a storage error when Cassandra preparation fails.
    pub async fn cassandra(
        cassandra: &CassandraConfiguration,
        keyed_state: &KeyedStateConfiguration,
    ) -> Result<Self, StateReaderError> {
        let store = CassandraStore::new(cassandra)
            .await
            .map_err(|error| StateReaderError::store(&error))?;
        let heartbeats = HeartbeatRegistry::new(String::new(), Duration::ZERO);
        let deps = cassandra_components(
            store,
            Owners::default(),
            keyed_state.reader_cache_size(),
            heartbeats,
            async { Ok(()) },
        )
        .await?;
        Ok(deps.with_default_read_cache_ttl(keyed_state.read_cache_ttl))
    }
}

impl<C> StateReaderDependencies<C, CassandraReaderBackend<C>>
where
    C: Codec,
    C::Payload: Clone,
{
    /// Builds Cassandra reader dependencies over a [`CassandraReaderBackend`]
    /// with a [`KafkaLoader`]. An unset `max_uncommitted` takes 64.
    ///
    /// # Errors
    ///
    /// Returns a storage error when Cassandra preparation or Kafka loader
    /// construction fails.
    pub async fn cassandra_with_loader(
        consumer: &ConsumerConfiguration,
        cassandra: &CassandraConfiguration,
        keyed_state: &KeyedStateConfiguration,
    ) -> Result<Self, StateReaderError> {
        Ok(Self::cassandra_with_loader_config(
            cassandra,
            LoaderConfiguration::for_consumer(
                consumer,
                MaxUncommitted::without_scheduler(consumer),
                keyed_state.subsystem.as_ref(),
            ),
            keyed_state.reader_cache_size(),
            consumer.stall_threshold,
        )
        .await?
        .with_default_read_cache_ttl(keyed_state.read_cache_ttl))
    }

    pub(crate) async fn cassandra_with_loader_config(
        cassandra: &CassandraConfiguration,
        loader: LoaderConfiguration,
        budget: NonZeroU64,
        stall_threshold: Duration,
    ) -> Result<Self, StateReaderError> {
        loader.kafka.require_live()?;
        let store = CassandraStore::new(cassandra)
            .await
            .map_err(|error| StateReaderError::store(&error))?;
        Self::cassandra_with_store(store, Owners::default(), loader, budget, stall_threshold).await
    }

    pub(crate) async fn cassandra_with_store(
        store: CassandraStore,
        owners: Owners,
        loader: LoaderConfiguration,
        budget: NonZeroU64,
        stall_threshold: Duration,
    ) -> Result<Self, StateReaderError> {
        let heartbeats = HeartbeatRegistry::new(loader.group_id.clone(), stall_threshold);
        let loader = KafkaLoader::new(loader, store.clone(), &heartbeats);
        cassandra_components(store, owners, budget, heartbeats.clone(), async {
            loader
                .await
                .map_err(|error| StateReaderError::store(&error))
        })
        .await
    }
}

impl<C, B> StateReaderDependencies<C, B>
where
    C: Codec,
    B: ReaderBackend<C>,
{
    fn build(backend: B, cache: ReaderCache, heartbeats: HeartbeatRegistry) -> Self {
        Self {
            routes: None,
            backend: Arc::new(backend),
            codec: PhantomData,
            cache,
            publications: PublicationCache::new(),
            heartbeats,
            default_read_cache_ttl: None,
            #[cfg(test)]
            instance_id: next_instance_id(),
        }
    }

    #[cfg(test)]
    pub(crate) fn from_parts(backend: B, cache: ReaderCache) -> Self {
        Self::build(
            backend,
            cache,
            HeartbeatRegistry::new("reader-test".to_owned(), Duration::from_secs(30)),
        )
    }

    /// Sets the fallback cache TTL for reads without an explicit policy.
    #[must_use]
    pub fn with_default_read_cache_ttl(mut self, ttl: Option<Duration>) -> Self {
        self.default_read_cache_ttl = ttl;
        self
    }

    /// Reports whether a heartbeat of this family is stalled.
    ///
    /// The Kafka loader registers a heartbeat, and so does a consumer over the
    /// family. A family with neither is never stalled.
    #[must_use]
    pub fn is_stalled(&self) -> bool {
        self.heartbeats.any_stalled()
    }

    pub(crate) fn backend(&self) -> &Arc<B> {
        &self.backend
    }

    pub(crate) fn cache(&self) -> &ReaderCache {
        &self.cache
    }

    pub(crate) fn default_read_cache_ttl(&self) -> Option<Duration> {
        self.default_read_cache_ttl
    }

    pub(crate) fn publications(&self) -> &PublicationCache {
        &self.publications
    }

    /// Only a consumer family gives out the registry. No heartbeat can then
    /// register on a family without a loader.
    pub(crate) fn heartbeats(&self) -> &HeartbeatRegistry
    where
        B: ConsumerReaderBackend<C>,
    {
        &self.heartbeats
    }

    pub(crate) async fn build_consumer_components(
        &self,
        inputs: ConsumerStorageInputs,
        keyed_state: &KeyedStateInputs,
    ) -> Result<ComponentsOf<C, B>, ConsumerError>
    where
        B: ConsumerReaderBackend<C> + ConsumerStorageBackend<C>,
    {
        self.backend
            .build_consumer_components(inputs, keyed_state)
            .await
    }

    #[cfg(test)]
    pub(crate) fn instance_id(&self) -> u64 {
        self.instance_id
    }
}

/// Prepares the reader queries over `store` and builds the loader
/// concurrently.
///
/// A failure in either drops the other, together with any loader it started.
async fn cassandra_components<C: Codec, L: Clone + Send + Sync + 'static>(
    store: CassandraStore,
    owners: Owners,
    budget: NonZeroU64,
    heartbeats: HeartbeatRegistry,
    loader: impl Future<Output = Result<L, StateReaderError>>,
) -> Result<StateReaderDependencies<C, CassandraReaderBackend<C, L>>, StateReaderError> {
    let keyspace = store.keyspace();
    let queries = async {
        try_join!(
            CellQueries::new(store.session(), keyspace),
            IdentityQueries::new(store.session(), keyspace),
            PublicationQueries::new(store.session(), keyspace),
            CassandraPeerDirectory::new(store.clone(), RegistrationTtl::DEFAULT),
        )
        .map_err(|error| StateReaderError::store(&error))
    };
    let ((cells, identities, publications, directory), loader) = try_join!(queries, loader)?;
    let cells = CassandraCellResources {
        session: store.clone(),
        queries: Arc::new(cells),
        owners,
    };
    let routes = Routes::new(cells.clone(), directory);
    let backend = ReaderComponents::new(
        cells,
        CassandraPublicationStore::new(store.clone(), Arc::new(publications)),
        CassandraDescriptorIdentityStore::new(store, Arc::new(identities)),
        loader,
    );
    let mut deps =
        StateReaderDependencies::build(backend, ReaderCache::with_budget(budget.get()), heartbeats);
    deps.routes = Some(Arc::new(routes));
    Ok(deps)
}
