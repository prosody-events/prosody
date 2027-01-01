//! Creates Cassandra and memory dependencies for partition assignments.

use crate::Codec;
use crate::consumer::middleware::deduplication::DeduplicationStoreProvider;
use crate::consumer::partition::Assignment;
use crate::decision::store::{CassandraDecisionStore, DecisionStore};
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
use crate::{query, segment::partition_segment_id, timers::TimerManager};
use educe::Educe;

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
    queries: Option<query::Subscriptions>,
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
        queries: Option<query::Subscriptions>,
    ) -> Self {
        Self {
            queries,
            client,
            cell,
            identity,
            dedup,
            routes,
            sends,
        }
    }
}

impl<DP, C> StateBackendFactory<query::Store> for CassandraStateBackendFactory<DP, C>
where
    DP: DeduplicationStoreProvider,
    C: Codec,
{
    type Backend = PartitionBackend<
        DP::Store,
        CassandraDescriptorIdentityStore,
        Cached<CassandraStore>,
        MarkerCheckSet,
        CassandraPublicationStore,
        PartitionSends<C, CassandraDecisionStore>,
    >;

    async fn start_queries(
        &self,
        cells: &Cached<CassandraStore>,
        topic: Topic,
        partition: Partition,
        timers: &TimerManager<query::Store>,
        assignment: &Assignment,
    ) {
        if let Some(queries) = &self.queries {
            let _ = queries
                .tx
                .send(query::Owner {
                    group: self.sends.group.clone(),
                    topic,
                    partition,
                    segment: partition_segment_id(topic, partition, &self.sends.group),
                    cells: cells.query_cells(),
                    registry: self.sends.registry.clone(),
                    timers: timers.clone(),
                    deferred: queries.deferred.get().cloned(),
                    assignment: assignment.clone(),
                })
                .await;
        }
    }

    fn for_partition(
        &self,
        topic: Topic,
        partition: Partition,
        _triggers: query::Store,
        assignment: Assignment,
    ) -> Self::Backend {
        let slot = self.client.slot();
        let dedup = self.dedup.create_store(topic, partition, &self.sends.group);
        let CassandraCellResources {
            session, queries, ..
        } = &self.cell;
        let cassandra = CassandraStore::new(
            session.clone(),
            queries.clone(),
            self.sends.registry.clone(),
        );
        let mut cell = Cached::new(slot.clone(), cassandra);
        if self.queries.is_some() {
            cell = cell.with_queries();
        }
        let routes = self.routes.clone();
        PartitionBackend::new(dedup, self.identity.clone(), cell, slot.into(), routes)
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
