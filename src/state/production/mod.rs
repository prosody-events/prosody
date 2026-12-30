//! Creates Cassandra and memory dependencies for partition assignments.

use crate::Codec;
use crate::consumer::middleware::deduplication::DeduplicationStoreProvider;
use crate::consumer::partition::Assignment;
use crate::decision::store::{CassandraDecisionStore, DecisionStore};
use crate::peer::router::grpc::state::Owner;
use crate::segment::partition_segment_id;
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
use crate::state::{MemoryBackend, PartitionBackend, StateBackendFactory};
use crate::timers::store::TriggerStore;
use crate::{Partition, Topic};
use educe::Educe;
use std::array;
use std::sync::Arc;
#[cfg(test)]
use tokio::sync::Notify;
use tokio::sync::{RwLock, Semaphore};

mod transactional;

#[cfg(test)]
pub(crate) use transactional::sending;
pub(crate) use transactional::{ClientSends, PartitionSends, SendInputs, SendsInitError};

/// Creates Cassandra stores and a cache slot for each partition assignment.
/// The slot's keyspace holds the committed cache and admission checks until
/// revocation. Stores use Cassandra alone until the keyspace exists.
#[derive(Educe)]
#[educe(Clone(bound = "DP: Clone"))]
pub(crate) struct CassandraStateBackendFactory<DP, C: Codec> {
    client: FjallClient,
    cell: CassandraCellResources,
    identity: CassandraDescriptorIdentityStore,
    dedup: DP,
    routes: Routes<CassandraPublicationStore>,
    /// The transactional sends. Its registry and group serve every store.
    sends: ClientSends<C, CassandraDecisionStore>,
}

impl<DP, C: Codec> CassandraStateBackendFactory<DP, C> {
    /// Creates the factory with shared cells, identities, dedup stores,
    /// routes, and transactional sends.
    #[must_use]
    pub(crate) fn new(
        client: FjallClient,
        cell: CassandraCellResources,
        identity: CassandraDescriptorIdentityStore,
        dedup: DP,
        routes: Routes<CassandraPublicationStore>,
        sends: ClientSends<C, CassandraDecisionStore>,
    ) -> Self {
        Self {
            client,
            cell,
            identity,
            dedup,
            routes,
            sends,
        }
    }
}

impl<DP, C, S> StateBackendFactory<S> for CassandraStateBackendFactory<DP, C>
where
    DP: DeduplicationStoreProvider,
    C: Codec,
    S: TriggerStore,
{
    type Backend = PartitionBackend<
        DP::Store,
        CassandraDescriptorIdentityStore,
        Cached<CassandraStore>,
        MarkerCheckSet,
        CassandraPublicationStore,
        PartitionSends<C, CassandraDecisionStore>,
    >;

    fn for_partition(
        &self,
        topic: Topic,
        partition: Partition,
        _triggers: S,
        assignment: Assignment,
    ) -> Self::Backend {
        let dedup = self.dedup.create_store(topic, partition, &self.sends.group);
        let registry = &self.sends.registry;
        let store = || {
            let CassandraCellResources { session, queries } = &self.cell;
            let lower = CassandraStore::new(session.clone(), queries.clone(), registry.clone());
            Cached::new(self.client.slot(), lower)
        };
        let cell = if registry.has_published() {
            let owner = assignment.reads.get_or_init(|| {
                Arc::new(Owner {
                    segment: partition_segment_id(topic, partition, &self.sends.group),
                    resources: self.cell.clone(),
                    cell: store(),
                    registry: registry.clone(),
                    phase: assignment.subscribe(),
                    hash: ahash::RandomState::new(),
                    limit: Arc::new(Semaphore::new(256)),
                    stripes: array::from_fn(|_| RwLock::new(())),
                    #[cfg(test)]
                    ready: Notify::new(),
                })
            });
            owner.cell.clone()
        } else {
            store()
        };
        let checks = cell.checks();
        let routes = self.routes.clone();
        PartitionBackend::new(dedup, self.identity.clone(), cell, checks, routes)
            .with_transactional(self.sends.for_partition(topic, partition, assignment))
    }
}

/// Shares memory cells and identities across partitions.
/// Memory assignments have no keyspace and admit each event.
/// The decision rows live in `D`, the store of the trigger backend.
#[derive(Educe)]
#[educe(Clone(bound = "DP: Clone, D: Clone"))]
pub(crate) struct MemoryStateBackendFactory<DP, C: Codec, D> {
    cells: MemoryCells,
    identity: MemoryDescriptorIdentityStore,
    dedup: DP,
    routes: Routes<MemoryPublicationStore>,
    /// The transactional sends. Its group names each dedup store.
    sends: ClientSends<C, D>,
}

impl<DP, C: Codec, D> MemoryStateBackendFactory<DP, C, D> {
    /// Creates the factory over a shared memory cell map and identity store.
    #[must_use]
    pub(crate) fn new(
        cells: MemoryCells,
        identity: MemoryDescriptorIdentityStore,
        dedup: DP,
        routes: Routes<MemoryPublicationStore>,
        sends: ClientSends<C, D>,
    ) -> Self {
        Self {
            cells,
            identity,
            dedup,
            routes,
            sends,
        }
    }
}

impl<DP, C, D, S> StateBackendFactory<S> for MemoryStateBackendFactory<DP, C, D>
where
    DP: DeduplicationStoreProvider,
    C: Codec,
    D: DecisionStore + Clone,
    S: TriggerStore,
{
    type Backend = MemoryBackend<DP::Store, MemoryCellStore, PartitionSends<C, D>>;

    fn for_partition(
        &self,
        topic: Topic,
        partition: Partition,
        _triggers: S,
        assignment: Assignment,
    ) -> Self::Backend {
        let dedup = self.dedup.create_store(topic, partition, &self.sends.group);
        let cell = MemoryCellStore::new(self.cells.clone());
        PartitionBackend::new(dedup, self.identity.clone(), cell, (), self.routes.clone())
            .with_transactional(self.sends.for_partition(topic, partition, assignment))
    }
}
