//! Concrete operational components for one monomorphized consumer backend.

use super::{ConsumerStorageInputs, StoreCreationError};
use crate::Codec;
use crate::cassandra::CassandraStore;
use crate::consumer::error::ConsumerError;
use crate::consumer::middleware::deduplication::DeduplicationStoreProvider;
use crate::consumer::middleware::deduplication::cassandra::CassandraDeduplicationStoreProvider;
use crate::consumer::middleware::deduplication::memory::MemoryDeduplicationStoreProvider;
use crate::consumer::middleware::deduplication::queries::DeduplicationQueries;
use crate::consumer::middleware::defer::message::store::CassandraMessageDeferStoreProvider;
use crate::consumer::middleware::defer::message::store::MessageDeferStoreProvider;
use crate::consumer::middleware::defer::message::store::cassandra::MessageQueries;
use crate::consumer::middleware::defer::segment::CassandraSegmentStore;
use crate::consumer::middleware::defer::timer::store::CassandraTimerDeferStoreProvider;
use crate::consumer::middleware::defer::timer::store::TimerDeferStoreProvider;
use crate::consumer::middleware::defer::timer::store::cassandra::queries::Queries as TimerQueries;
use crate::consumer::wiring::state::{
    CassandraStateProvider, KeyedStateInputs, MemoryStateProvider, memory_state_provider,
};
use crate::decision::store::MemoryDecisionStore;
use crate::loader::MessageLoader;
use crate::loader::{KafkaLoader, MemoryLoader};
use crate::otel::SpanRelation;
use crate::query::Subscriptions;
use crate::state::cassandra::{
    CassandraCellResources, CassandraDescriptorIdentityStore, CassandraPublicationStore,
};
use crate::state::manager::{PartitionStateManager, PartitionStateProvider};
use crate::state::memory::{MemoryCells, MemoryDescriptorIdentityStore, MemoryPublicationStore};
use crate::state::production::CassandraStateBackendFactory;
use crate::state::session::EventSession;
use crate::timers::store::TriggerStoreProvider;
use crate::timers::store::cassandra::CassandraTriggerStoreProvider;
use crate::timers::store::memory::InMemoryTriggerStoreProvider;
use futures::TryFutureExt;
use std::sync::Arc;
use tokio::try_join;
use tracing::debug;

/// Providers and state wiring selected by one concrete backend.
pub(crate) struct ConsumerComponents<T, D, S, L> {
    pub(crate) trigger: T,
    pub(crate) dedup: D,
    pub(crate) state: S,
    pub(crate) loader: L,
}

pub(crate) type ComponentsOf<C, B> = ConsumerComponents<
    <B as ConsumerStorageBackend<C>>::Trigger,
    <B as ConsumerStorageBackend<C>>::Dedup,
    <B as ConsumerStorageBackend<C>>::State,
    <B as ConsumerStorageBackend<C>>::EventLoader,
>;

/// Builds one concrete operational component family.
pub(crate) trait ConsumerStorageBackend<C>: Send + Sync + Sized
where
    C: Codec,
    <<Self::State as PartitionStateProvider<
        <Self::Trigger as TriggerStoreProvider>::Store,
    >>::Manager as PartitionStateManager>::Session: EventSession<Loader = Self::EventLoader>,
{
    type Trigger: TriggerStoreProvider;
    type Messages: MessageDeferStoreProvider;
    type Timers: TimerDeferStoreProvider;
    type Dedup: DeduplicationStoreProvider;
    type State: PartitionStateProvider<<Self::Trigger as TriggerStoreProvider>::Store>;
    type EventLoader: MessageLoader<Payload = C::Payload> + 'static;

    fn query_loader(&self) -> Option<KafkaLoader<C>> {
        None
    }

    /// Gives pipeline queries access to the deferred timer queue.
    fn query_timers(_queries: &Subscriptions, _timers: &Self::Timers) {}

    fn build_consumer_components(
        &self,
        inputs: ConsumerStorageInputs,
        keyed_state: &KeyedStateInputs,
    ) -> impl Future<Output = Result<ComponentsOf<C, Self>, ConsumerError>> + Send;

    /// Builds the defer store providers. Only pipeline mode defers, so only it
    /// sets the capacity of their shared cache.
    fn defer_providers(
        &self,
        cache_size: usize,
        timer_spans: SpanRelation,
    ) -> impl Future<Output = Result<(Self::Messages, Self::Timers), ConsumerError>> + Send;
}

pub(crate) async fn memory<C>(
    keyed_state: &KeyedStateInputs,
    cells: MemoryCells,
    publications: MemoryPublicationStore,
    identities: MemoryDescriptorIdentityStore,
    loader: MemoryLoader<C::Payload>,
) -> Result<
    ConsumerComponents<
        InMemoryTriggerStoreProvider,
        MemoryDeduplicationStoreProvider,
        MemoryStateProvider<C, MemoryDecisionStore>,
        MemoryLoader<C::Payload>,
    >,
    ConsumerError,
>
where
    C: Codec,
    C::Payload: crate::EventIdentity + crate::EventType + Clone + Send + Sync + 'static,
{
    let trigger = InMemoryTriggerStoreProvider::new();
    let dedup = MemoryDeduplicationStoreProvider::new();
    let routes = keyed_state.memory_routes(publications)?;
    let state = memory_state_provider::<C, _>(
        keyed_state,
        dedup.clone(),
        cells,
        identities,
        loader.clone(),
        routes,
        &trigger,
    )
    .await?;
    Ok(ConsumerComponents {
        trigger,
        dedup,
        state,
        loader,
    })
}

pub(crate) async fn cassandra<C>(
    inputs: ConsumerStorageInputs,
    keyed_state: &KeyedStateInputs,
    cells: CassandraCellResources,
    identities: CassandraDescriptorIdentityStore,
    publications: CassandraPublicationStore,
    loader: KafkaLoader<C>,
) -> Result<
    ConsumerComponents<
        CassandraTriggerStoreProvider,
        CassandraDeduplicationStoreProvider,
        CassandraStateProvider<C>,
        KafkaLoader<C>,
    >,
    ConsumerError,
>
where
    C: Codec,
    C::Payload: crate::EventIdentity + crate::EventType + Clone + Send + Sync + 'static,
{
    debug!(
        ttl_secs = inputs.dedup_ttl.seconds(),
        "deduplication store TTL"
    );

    let store = cells.session.clone();
    let keyspace = store.keyspace();
    let session = store.session();
    let paired = async {
        let trigger = CassandraTriggerStoreProvider::with_store(store.clone(), keyspace)
            .await
            .map_err(creation_error)?;
        let sends = keyed_state.sends(&trigger, loader.backstop.clone()).await?;
        Ok::<_, ConsumerError>((trigger, sends))
    };
    let ((trigger, sends), dedup_queries, routes, cache) = try_join!(
        paired,
        DeduplicationQueries::new(session, keyspace).map_err(creation_error),
        keyed_state.cassandra_routes(publications),
        keyed_state.open_cache(),
    )?;

    let dedup = CassandraDeduplicationStoreProvider::new(
        store,
        Arc::new(dedup_queries),
        inputs.dedup_ttl,
        inputs.dedup_cache_capacity,
    );
    let backend = CassandraStateBackendFactory::new(
        cache,
        cells,
        identities,
        dedup.clone(),
        routes,
        sends,
        keyed_state.queries.clone(),
    );
    let state = keyed_state.provider(backend, loader.clone());
    Ok(ConsumerComponents {
        trigger,
        dedup,
        state,
        loader,
    })
}

/// Builds the Cassandra defer store providers over `store`. Both providers
/// share one segment store.
pub(crate) async fn cassandra_defer(
    store: &CassandraStore,
    cache_size: usize,
    timer_spans: SpanRelation,
) -> Result<
    (
        CassandraMessageDeferStoreProvider,
        CassandraTimerDeferStoreProvider,
    ),
    ConsumerError,
> {
    let keyspace = store.keyspace();
    let session = store.session();
    let (segment, message_queries, timer_queries) = try_join!(
        CassandraSegmentStore::new(store.clone(), keyspace).map_err(creation_error),
        MessageQueries::new(session, keyspace).map_err(creation_error),
        TimerQueries::new(session, keyspace).map_err(creation_error),
    )?;

    let messages = CassandraMessageDeferStoreProvider::new(
        store.clone(),
        Arc::new(message_queries),
        segment.clone(),
        cache_size,
    );
    let timers = CassandraTimerDeferStoreProvider::new(
        store.clone(),
        Arc::new(timer_queries),
        segment,
        timer_spans,
        cache_size,
    );
    Ok((messages, timers))
}

/// Converts a store preparation failure into a consumer construction error.
fn creation_error(error: impl Into<StoreCreationError>) -> ConsumerError {
    error.into().into()
}
