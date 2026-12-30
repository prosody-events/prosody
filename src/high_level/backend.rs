//! Compile-time storage choices for the high-level client.

use crate::cassandra::CassandraStore;
use crate::codec::Codec;
use crate::consumer::ConsumerError;
use crate::high_level::deps::ReaderConfiguration;
use crate::loader::MemoryLoader;
use crate::peer::router::grpc::state::Owners;
use crate::peer::{GrpcRouter, LocalRouter, PeerConfiguration, Router};
use crate::state::memory::{MemoryCells, MemoryDescriptorIdentityStore, MemoryPublicationStore};
use crate::state_reader::{
    CassandraReaderBackend, MemoryReaderBackend, ReaderBackend, StateReaderDependencies,
    StateReaderError,
};
use std::future::ready;
use std::marker::PhantomData;

mod sealed {
    pub trait Sealed {}
}

/// Binds the components of one built-in high-level storage choice.
///
/// This trait compresses the concrete client types. Downstream implementations
/// are not supported; use [`MemoryClientBackend`] or
/// [`CassandraClientBackend`].
pub trait ClientBackend<C>: sealed::Sealed + Clone + Send + Sync + 'static
where
    C: Codec,
{
    /// Reader components shared with the consumer.
    type Reader: ReaderBackend<C>;
    /// Peer route selected with this backend.
    type Router: Router;

    /// Builds the shared reader components.
    fn build_reader<'a>(
        &'a self,
        config: &'a ReaderConfiguration,
    ) -> impl Future<Output = Result<StateReaderDependencies<C, Self::Reader>, StateReaderError>>
    + Send
    + use<'a, Self, C>;

    /// Builds the peer route over the shared reader backend.
    fn build_router<'a>(
        &'a self,
        config: &'a PeerConfiguration,
    ) -> impl Future<Output = Result<Self::Router, ConsumerError>> + Send + use<'a, Self, C>;
}

/// In-memory high-level client backend, for tests and mock mode only.
///
/// The backend constructs one store family shared by readers and consumers.
/// Its stores and its [`MemoryLoader`] keep everything in unbounded maps and
/// need no external service, so it never serves production traffic.
pub struct MemoryClientBackend<C: Codec> {
    cells: MemoryCells,
    publications: MemoryPublicationStore,
    identities: MemoryDescriptorIdentityStore,
    loader: MemoryLoader<C::Payload>,
}

impl<C> MemoryClientBackend<C>
where
    C: Codec,
    C::Payload: Send + Sync + 'static,
{
    /// Selects in-memory storage.
    #[must_use]
    pub fn new() -> Self {
        Self {
            cells: MemoryCells::new(),
            publications: MemoryPublicationStore::new(),
            identities: MemoryDescriptorIdentityStore::new(),
            loader: MemoryLoader::new(),
        }
    }
}

impl<C: Codec> Clone for MemoryClientBackend<C> {
    fn clone(&self) -> Self {
        Self {
            cells: self.cells.clone(),
            publications: self.publications.clone(),
            identities: self.identities.clone(),
            loader: self.loader.clone(),
        }
    }
}

impl<C> Default for MemoryClientBackend<C>
where
    C: Codec,
    C::Payload: Send + Sync + 'static,
{
    fn default() -> Self {
        Self::new()
    }
}

impl<C: Codec> sealed::Sealed for MemoryClientBackend<C> {}

impl<C> ClientBackend<C> for MemoryClientBackend<C>
where
    C: Codec,
    C::Payload: Clone,
{
    type Reader = MemoryReaderBackend<C>;
    type Router = LocalRouter;

    fn build_reader<'a>(
        &'a self,
        config: &'a ReaderConfiguration,
    ) -> impl Future<Output = Result<StateReaderDependencies<C, Self::Reader>, StateReaderError>>
    + use<'a, C> {
        ready(Ok(StateReaderDependencies::memory(
            config.group_id.clone(),
            config.stall_threshold,
            self.cells.clone(),
            self.publications.clone(),
            self.identities.clone(),
            self.loader.clone(),
            config.cache_size,
        )
        .with_default_read_cache_ttl(config.cache_ttl)))
    }

    async fn build_router(
        &self,
        _config: &PeerConfiguration,
    ) -> Result<Self::Router, ConsumerError> {
        LocalRouter::new().await
    }
}

/// Cassandra high-level client backend.
pub struct CassandraClientBackend<C> {
    owners: Owners,
    store: CassandraStore,
    codec: PhantomData<fn() -> C>,
}

impl<C> CassandraClientBackend<C> {
    /// Selects Cassandra storage.
    #[must_use]
    pub fn new(store: CassandraStore) -> Self {
        Self {
            store,
            owners: Owners::default(),
            codec: PhantomData,
        }
    }
}

impl<C> Clone for CassandraClientBackend<C> {
    fn clone(&self) -> Self {
        Self {
            owners: self.owners.clone(),
            store: self.store.clone(),
            codec: PhantomData,
        }
    }
}

impl<C> sealed::Sealed for CassandraClientBackend<C> {}

impl<C> ClientBackend<C> for CassandraClientBackend<C>
where
    C: Codec,
    C::Payload: Clone,
{
    type Reader = CassandraReaderBackend<C>;
    type Router = GrpcRouter;

    async fn build_reader(
        &self,
        config: &ReaderConfiguration,
    ) -> Result<StateReaderDependencies<C, Self::Reader>, StateReaderError> {
        Ok(StateReaderDependencies::cassandra_with_store(
            self.store.clone(),
            self.owners.clone(),
            config.loader.clone(),
            config.cache_size,
            config.stall_threshold,
        )
        .await?
        .with_default_read_cache_ttl(config.cache_ttl))
    }

    async fn build_router(
        &self,
        config: &PeerConfiguration,
    ) -> Result<Self::Router, ConsumerError> {
        GrpcRouter::with_owners(config, self.store.clone(), self.owners.clone()).await
    }
}
