//! Concrete component families used by standalone readers.

use crate::codec::Codec;
use crate::consumer::middleware::deduplication::{
    CassandraDeduplicationStoreProvider, MemoryDeduplicationStoreProvider,
};
use crate::consumer::middleware::defer::message::store::{
    CassandraMessageDeferStoreProvider, MemoryMessageDeferStoreProvider,
};
use crate::consumer::middleware::defer::timer::store::{
    CassandraTimerDeferStoreProvider, MemoryTimerDeferStoreProvider,
};
use crate::consumer::storage::components::{cassandra, cassandra_defer, memory};
use crate::consumer::storage::{ComponentsOf, ConsumerStorageBackend, ConsumerStorageInputs};
use crate::consumer::{
    CassandraStateProvider, ConsumerError, KeyedStateInputs, MemoryStateProvider,
};
use crate::decision::store::MemoryDecisionStore;
use crate::error::ClassifyError;
use crate::loader::{KafkaLoader, MemoryLoader};
use crate::otel::SpanRelation;
use crate::query::Subscriptions;
use crate::state::cassandra::{
    CassandraCellResources, CassandraDescriptorIdentityStore, CassandraPublicationStore,
};
use crate::state::cell::{Presence, Projection, Values};
use crate::state::cell_key::{CellKey, CellRef, Scan, Section};
use crate::state::descriptor_identity::DescriptorIdentityStore;
use crate::state::identity::CollectionId;
use crate::state::memory::{MemoryCells, MemoryDescriptorIdentityStore, MemoryPublicationStore};
use crate::state::publication::PublicationStore;
use crate::state::store::{Answers, ReadBatch};
use crate::timers::store::cassandra::CassandraTriggerStoreProvider;
use crate::timers::store::memory::InMemoryTriggerStoreProvider;
use futures::{Stream, TryStreamExt};
use std::convert::Infallible;
use std::error::Error;
use std::future::ready;
use std::marker::PhantomData;

#[cfg(test)]
use crate::codec::JsonCodec;
#[cfg(test)]
use crate::state::access::StateAccessError;
#[cfg(test)]
use crate::state::tests::support::ScriptedPublicationStore;
#[cfg(test)]
use crate::state_reader::tests::support::{CountingIdentityStore, ScriptedCellSource};

/// Supplies the error type for committed cell reads.
pub trait CellSource: Clone + Send + Sync + 'static {
    /// Read failure.
    type Error: ClassifyError + Error + Send + Sync + 'static;
}

/// Reads one projection through collection evidence without a partition owner.
pub trait CommittedCellSource<P: Projection>: CellSource {
    /// Reads one committed cell.
    fn load<'a>(
        &'a self,
        id: &'a CollectionId,
        cell: CellRef<'a>,
    ) -> impl Future<Output = Result<Option<P::Payload>, Self::Error>> + Send + use<'a, Self, P>;

    /// Returns one committed answer for each input coordinate, in input order.
    fn load_many<'buf, 'a>(
        &'a self,
        id: &'a CollectionId,
        section: Section,
        batch: &'a ReadBatch<'buf>,
    ) -> impl Future<Output = Result<Answers<Option<P::Payload>>, Self::Error>>
    + Send
    + use<'buf, 'a, Self, P>;

    /// Streams committed cells in scan order.
    fn scan<'a>(
        &'a self,
        id: &'a CollectionId,
        scan: Scan<'a>,
    ) -> impl Stream<Item = Result<(CellKey, P::Payload), Self::Error>> + Send + use<'a, Self, P>;
}

impl CellSource for MemoryCells {
    type Error = Infallible;
}

impl<P: Projection> CommittedCellSource<P> for MemoryCells {
    async fn load(
        &self,
        id: &CollectionId,
        cell: CellRef<'_>,
    ) -> Result<Option<P::Payload>, Self::Error> {
        Ok(self.read_committed(id, cell).await.map(P::from_value))
    }

    fn load_many<'buf, 'a>(
        &'a self,
        id: &'a CollectionId,
        section: Section,
        batch: &'a ReadBatch<'buf>,
    ) -> impl Future<Output = Result<Answers<Option<P::Payload>>, Self::Error>> + Send + use<'buf, 'a, P>
    {
        self.read_committed_many::<P>(id, section, batch)
    }

    fn scan<'a>(
        &'a self,
        id: &'a CollectionId,
        scan: Scan<'a>,
    ) -> impl Stream<Item = Result<(CellKey, P::Payload), Self::Error>> + Send + use<'a, P> {
        self.scan_committed(id, scan)
            .map_ok(|(key, value)| (key, P::from_value(value)))
    }
}

#[cfg(test)]
impl CellSource for ScriptedCellSource {
    type Error = StateAccessError;
}

#[cfg(test)]
impl<P: Projection> CommittedCellSource<P> for ScriptedCellSource {
    async fn load(
        &self,
        id: &CollectionId,
        cell: CellRef<'_>,
    ) -> Result<Option<P::Payload>, Self::Error> {
        let read = self.read_committed(id, cell).await;
        // The test barrier holds each reader after its read and before its
        // answer.
        self.meet().await;
        read.map(|value| value.map(P::from_value))
    }

    fn load_many<'buf, 'a>(
        &'a self,
        id: &'a CollectionId,
        section: Section,
        batch: &'a ReadBatch<'buf>,
    ) -> impl Future<Output = Result<Answers<Option<P::Payload>>, Self::Error>> + Send + use<'buf, 'a, P>
    {
        self.read_committed_many::<P>(id, section, batch)
    }

    fn scan<'a>(
        &'a self,
        id: &'a CollectionId,
        scan: Scan<'a>,
    ) -> impl Stream<Item = Result<(CellKey, P::Payload), Self::Error>> + Send + use<'a, P> {
        self.scan_committed(id, scan)
            .map_ok(|(key, value)| (key, P::from_value(value)))
    }
}

/// The cells, routing rows, identities, and loader of one reader composition.
pub trait ReaderBackend<C>: Send + Sync + 'static
where
    C: Codec,
{
    /// Committed cell source.
    type Cells: CommittedCellSource<Values> + CommittedCellSource<Presence>;
    /// Routing-row store.
    type Publications: PublicationStore;
    /// Frozen descriptor-identity store.
    type Identities: DescriptorIdentityStore;
    /// The loader that a message reference cell resolves through: a
    /// [`MessageLoader`](crate::loader::MessageLoader), or `()` for a family
    /// without one. A message cell names its loader type, so a read of it
    /// compiles only over a family whose loader has that type.
    type Loader: Clone + Send + Sync + 'static;

    /// Committed cell source.
    fn cells(&self) -> &Self::Cells;
    /// Routing-row store.
    fn publications(&self) -> &Self::Publications;
    /// Descriptor-identity store.
    fn identities(&self) -> &Self::Identities;
    /// The loader, or `()`.
    fn loader(&self) -> &Self::Loader;
}

/// Reader family that can also supply a consumer's matching stores.
pub(crate) trait ConsumerReaderBackend<C>:
    ReaderBackend<C> + ConsumerStorageBackend<C>
where
    C: Codec,
{
}

impl<C, B> ConsumerReaderBackend<C> for B
where
    C: Codec,
    B: ReaderBackend<C> + ConsumerStorageBackend<C>,
{
}

/// One concrete reader component family.
#[derive(Clone)]
pub struct ReaderComponents<C, S, P, I, L> {
    cells: S,
    publications: P,
    identities: I,
    loader: L,
    codec: PhantomData<fn() -> C>,
}

impl<C, S, P, I, L> ReaderComponents<C, S, P, I, L> {
    pub(crate) fn new(cells: S, publications: P, identities: I, loader: L) -> Self {
        Self {
            cells,
            publications,
            identities,
            loader,
            codec: PhantomData,
        }
    }

    /// Returns the cell component for another shared client component.
    #[cfg(test)]
    pub(crate) const fn cells_ref(&self) -> &S {
        &self.cells
    }
}

impl<C, S, P, I, L> ReaderBackend<C> for ReaderComponents<C, S, P, I, L>
where
    C: Codec,
    S: CommittedCellSource<Values> + CommittedCellSource<Presence>,
    P: PublicationStore,
    I: DescriptorIdentityStore,
    L: Clone + Send + Sync + 'static,
{
    type Cells = S;
    type Identities = I;
    type Loader = L;
    type Publications = P;

    fn cells(&self) -> &S {
        &self.cells
    }

    fn publications(&self) -> &P {
        &self.publications
    }

    fn identities(&self) -> &I {
        &self.identities
    }

    fn loader(&self) -> &L {
        &self.loader
    }
}

/// Cassandra stores with the message loader `L`.
///
/// The default loader is a [`KafkaLoader`]. With `L = ()`, the family has no
/// loader and starts no Kafka client. A reader over it reads every cell type
/// except a Kafka message reference.
pub type CassandraReaderBackend<C, L = KafkaLoader<C>> = ReaderComponents<
    C,
    CassandraCellResources,
    CassandraPublicationStore,
    CassandraDescriptorIdentityStore,
    L,
>;

/// In-memory stores and loader.
pub type MemoryReaderBackend<C> = ReaderComponents<
    C,
    MemoryCells,
    MemoryPublicationStore,
    MemoryDescriptorIdentityStore,
    MemoryLoader<<C as Codec>::Payload>,
>;

impl<C> ConsumerStorageBackend<C> for CassandraReaderBackend<C>
where
    C: Codec,
    C::Payload: crate::EventIdentity + crate::EventType + Clone + Send + Sync + 'static,
{
    type Dedup = CassandraDeduplicationStoreProvider;
    type EventLoader = KafkaLoader<C>;
    type Messages = CassandraMessageDeferStoreProvider;
    type State = CassandraStateProvider<C>;
    type Timers = CassandraTimerDeferStoreProvider;
    type Trigger = CassandraTriggerStoreProvider;

    fn query_loader(&self) -> Option<KafkaLoader<C>> {
        Some(self.loader.clone())
    }

    fn query_timers(queries: &Subscriptions, timers: &Self::Timers) {
        queries.deferred.get_or_init(|| timers.reader());
    }

    async fn build_consumer_components(
        &self,
        inputs: ConsumerStorageInputs,
        keyed_state: &KeyedStateInputs,
    ) -> Result<ComponentsOf<C, Self>, ConsumerError> {
        cassandra::<C>(
            inputs,
            keyed_state,
            self.cells().clone(),
            self.identities().clone(),
            self.publications().clone(),
            self.loader().clone(),
        )
        .await
    }

    async fn defer_providers(
        &self,
        cache_size: usize,
        timer_spans: SpanRelation,
    ) -> Result<(Self::Messages, Self::Timers), ConsumerError> {
        cassandra_defer(&self.cells().session, cache_size, timer_spans).await
    }
}

impl<C> ConsumerStorageBackend<C> for MemoryReaderBackend<C>
where
    C: Codec,
    C::Payload: crate::EventIdentity + crate::EventType + Clone + Send + Sync + 'static,
{
    type Dedup = MemoryDeduplicationStoreProvider;
    type EventLoader = MemoryLoader<C::Payload>;
    type Messages = MemoryMessageDeferStoreProvider;
    type State = MemoryStateProvider<C, MemoryDecisionStore>;
    type Timers = MemoryTimerDeferStoreProvider;
    type Trigger = InMemoryTriggerStoreProvider;

    async fn build_consumer_components(
        &self,
        _inputs: ConsumerStorageInputs,
        keyed_state: &KeyedStateInputs,
    ) -> Result<ComponentsOf<C, Self>, ConsumerError> {
        memory::<C>(
            keyed_state,
            self.cells().clone(),
            self.publications().clone(),
            self.identities().clone(),
            self.loader().clone(),
        )
        .await
    }

    fn defer_providers(
        &self,
        _cache_size: usize,
        timer_spans: SpanRelation,
    ) -> impl Future<Output = Result<(Self::Messages, Self::Timers), ConsumerError>> + Send {
        ready(Ok((
            MemoryMessageDeferStoreProvider::new(),
            MemoryTimerDeferStoreProvider::with_linking(timer_spans),
        )))
    }
}

#[cfg(test)]
pub(crate) type ScriptedReaderBackend = ReaderComponents<
    JsonCodec,
    ScriptedCellSource,
    ScriptedPublicationStore,
    CountingIdentityStore,
    MemoryLoader<serde_json::Value>,
>;
