//! Creates Cassandra and memory dependencies for partition assignments.

use crate::ConsumerGroup;
use crate::consumer::partition::ShutdownPhase;
use crate::consumer::middleware::deduplication::DeduplicationStoreProvider;
use crate::state::cached::Cached;
use crate::state::cassandra::{
    CassandraCellResources, CassandraDescriptorIdentityStore, CassandraPublicationStore,
    CassandraStore,
};
use crate::state::fjall::{FjallClient, MarkerCheckSet};
use crate::state::memory::{
    MemoryCellStore, MemoryCells, MemoryDescriptorIdentityStore, MemoryPublicationStore,
};
use crate::state::publisher::Routes;
use crate::state::registry::CollectionDefRegistry;
use crate::state::{MemoryBackend, PartitionBackend, StateBackendFactory};
use crate::timers::store::TriggerStore;
use crate::{Partition, Topic};
use std::sync::Arc;
use tokio::sync::watch;

/// Creates Cassandra stores and a cache slot for each partition assignment.
/// The slot's keyspace holds the committed cache and admission checks until
/// revocation. Stores use Cassandra alone until the keyspace exists.
#[derive(Clone)]
pub(crate) struct CassandraStateBackendFactory<DP> {
    client: FjallClient,
    cell: CassandraCellResources,
    identity: CassandraDescriptorIdentityStore,
    registry: Arc<CollectionDefRegistry>,
    dedup: DP,
    consumer_group: ConsumerGroup,
    routes: Routes<CassandraPublicationStore>,
}

impl<DP> CassandraStateBackendFactory<DP> {
    /// Creates the factory with shared cells, identities, registry, dedup
    /// stores, and routes.
    #[must_use]
    pub(crate) fn new(
        client: FjallClient,
        cell: CassandraCellResources,
        identity: CassandraDescriptorIdentityStore,
        registry: Arc<CollectionDefRegistry>,
        dedup: DP,
        consumer_group: ConsumerGroup,
        routes: Routes<CassandraPublicationStore>,
    ) -> Self {
        Self {
            client,
            cell,
            identity,
            registry,
            dedup,
            consumer_group,
            routes,
        }
    }
}

impl<DP, S> StateBackendFactory<S> for CassandraStateBackendFactory<DP>
where
    DP: DeduplicationStoreProvider,
    S: TriggerStore,
{
    type Backend = PartitionBackend<
        DP::Store,
        CassandraDescriptorIdentityStore,
        Cached<CassandraStore>,
        MarkerCheckSet,
        CassandraPublicationStore,
    >;

    fn for_partition(
        &self,
        topic: Topic,
        partition: Partition,
        _triggers: S,
        _phase: watch::Receiver<ShutdownPhase>,
    ) -> Self::Backend {
        let slot = self.client.slot();
        let dedup = self
            .dedup
            .create_store(topic, partition, &self.consumer_group);
        let CassandraCellResources { session, queries } = &self.cell;
        let cassandra =
            CassandraStore::new(session.clone(), queries.clone(), self.registry.clone());
        let cell = Cached::new(slot.clone(), cassandra);
        let routes = self.routes.clone();
        PartitionBackend::new(dedup, self.identity.clone(), cell, slot.into(), routes)
    }
}

/// Shares memory cells and identities across partitions.
/// Memory assignments have no keyspace and admit each event.
#[derive(Clone)]
pub(crate) struct MemoryStateBackendFactory<DP> {
    cells: MemoryCells,
    identity: MemoryDescriptorIdentityStore,
    dedup: DP,
    consumer_group: ConsumerGroup,
    routes: Routes<MemoryPublicationStore>,
}

impl<DP> MemoryStateBackendFactory<DP> {
    /// Creates the factory over a shared memory cell map and identity store.
    /// See [`CassandraStateBackendFactory::new`] for the `dedup`/`registry`
    /// contract.
    #[must_use]
    pub(crate) fn new(
        cells: MemoryCells,
        identity: MemoryDescriptorIdentityStore,
        dedup: DP,
        consumer_group: ConsumerGroup,
        routes: Routes<MemoryPublicationStore>,
    ) -> Self {
        Self {
            cells,
            identity,
            dedup,
            consumer_group,
            routes,
        }
    }
}

impl<DP, S> StateBackendFactory<S> for MemoryStateBackendFactory<DP>
where
    DP: DeduplicationStoreProvider,
    S: TriggerStore,
{
    type Backend = MemoryBackend<DP::Store, MemoryCellStore>;

    fn for_partition(
        &self,
        topic: Topic,
        partition: Partition,
        _triggers: S,
        _phase: watch::Receiver<ShutdownPhase>,
    ) -> Self::Backend {
        let dedup = self
            .dedup
            .create_store(topic, partition, &self.consumer_group);
        let cell = MemoryCellStore::new(self.cells.clone());
        PartitionBackend::new(dedup, self.identity.clone(), cell, (), self.routes.clone())
    }
}
