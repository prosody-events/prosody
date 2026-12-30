//! The public standalone reader.
//!
//! [`StateReader`] is the cross-group read entry point. Given a published
//! collection's descriptor and the subsystem it routes under, it discovers the
//! collection's publication sources and validates each source's frozen identity
//! against the descriptor. Reads observe the **committed** state of at most one
//! source per operation (probe-and-pin; see
//! [`ReadSession`](super::session::ReadSession)).
//!
//! Point reads acquire a session and bind a collection handle.
//! Map and set queries bind the collection and use the shared query executor.
//! Deque queries bind a handle and use its query.
//! Owner and reader sessions use the same collection methods.
//! Message reference cells use the loader from the session's backend.
//!
//! [`acquisition`] owns source discovery, snapshot refresh, and retries.

#![expect(
    clippy::multiple_inherent_impl,
    reason = "the acquisition state machine is its own impl beside the state it owns"
)]

pub(crate) mod acquisition;
mod admission;
mod map;
mod query;
mod set;

pub use map::MapReadItem;

use crate::Key;
use crate::codec::Codec;
use crate::error::ErrorCategory;
use crate::state::StateName;
use crate::state::access::StateAccessError::Unavailable;
use crate::state::descriptor::{
    CellType, ContextOf, DequeDescriptor, FromSession, ResolvedOf, StateDescriptor, ValueDescriptor,
};
use crate::state::order_codec::UnitKey;
use crate::state::{DequeQuery, DequeRead, ReadQuery, ReadSource};
use crate::state_reader::deps::StateReaderDependencies;
use crate::state_reader::error::StateReaderError;
use crate::state_reader::session::{ReadSession, ReaderCollectionDef, ReaderContext};
use crate::state_reader::{MemoryReaderBackend, ReaderBackend};
use crate::subsystem::SubsystemName;
use acquisition::{DEFAULT_REFRESH_INTERVAL, PublicationSnapshot};
use bytes::Bytes;
use educe::Educe;
use futures::{Stream, StreamExt};
use quanta::Clock;
use std::sync::Arc;
use std::time::Duration;
use tokio::task::coop::cooperative;
use tonic::Code;

/// Selects the source for point reads. Batches and scans use the standalone
/// reader.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum FallbackPolicy {
    /// Try the owner first. The standalone cache can return older data on
    /// failure.
    PreferOwner,
    /// Fail a point read if the owner cannot answer.
    OwnerOnly,
    /// Use only the standalone reader and its configured cache.
    Standalone,
}

/// A cross-group, read-only view over a published keyed-state collection.
///
/// Built from a [`StateReaderDependencies`] bundle with [`StateReader::new`].
/// Each operation reads one source. Positive collection evidence makes a
/// committed provisional value visible before the owner applies it.
/// Committed clears restrict scans to their frozen survivors.
/// The owner shares its cache with event handlers. The read-cache TTL
/// applies only to the standalone reader.
///
/// The reader is generic over the collection descriptor `D` and the message
/// codec `C`. The read methods live in descriptor-specialized impl blocks for
/// Value, Map, Set, and Deque. Each is a thin bind-and-delegate over the shared
/// read machinery.
#[derive(Educe)]
#[educe(Clone(bound = "D: Clone"))]
pub struct StateReader<D, C: Codec, B = MemoryReaderBackend<C>> {
    descriptor: D,
    subsystem: SubsystemName,
    /// The collection addressed and the handles every session clones.
    context: ReaderContext<C, B>,
    clock: Clock,
    refresh_interval: Duration,
    publication: Arc<PublicationSnapshot>,
    /// The source bundle's construction id, copied verbatim so a test can prove
    /// two readers descend from the same [`StateReaderDependencies`]
    /// construction.
    #[cfg(test)]
    deps_instance_id: u64,
}

impl<D, C, B> StateReader<D, C, B>
where
    D: StateDescriptor,
    C: Codec,
    B: ReaderBackend<C>,
{
    /// Send an ephemeral query to the owner without fallback.
    ///
    /// # Errors
    /// The key must have one publication source. The owner must reply within
    /// 250 ms.
    pub async fn query<K: Into<Key>>(
        &self,
        key: K,
        payload: Bytes,
    ) -> Result<Bytes, StateReaderError> {
        let key = key.into();
        require_key(&key)?;
        let snapshot = self.snapshot().await?;
        let ([source], Some(routes)) = (snapshot.sources(), &self.context.routes) else {
            return Err(Unavailable.into());
        };
        let id = self.context.collection_id(source, key)?;
        routes
            .query(&id, payload)
            .await
            .map_err(|code| StateReaderError::Store {
                message: format!("owner query failed: {code}"),
                category: match code {
                    Code::InvalidArgument
                    | Code::PermissionDenied
                    | Code::Unauthenticated
                    | Code::Unimplemented
                    | Code::FailedPrecondition => ErrorCategory::Permanent,
                    _ => ErrorCategory::Transient,
                },
            })
    }

    /// Sets the point read policy. The default is
    /// [`FallbackPolicy::PreferOwner`].
    #[must_use]
    pub fn with_fallback_policy(mut self, policy: FallbackPolicy) -> Self {
        self.context.policy = policy;
        self
    }

    /// Builds a reader over the shared `deps` bundle for `descriptor`, routed
    /// under `subsystem`.
    ///
    /// The reader clones its stores, its loader if the family has one, and its
    /// byte-budgeted cache from `deps`. Several readers built from one bundle
    /// share one session and one cache. This function validates the effective
    /// read-cache TTL and the collection name.
    ///
    /// # Errors
    ///
    /// Returns [`StateReaderError::InvalidReadCache`] when the effective
    /// read-cache TTL is zero, or [`StateReaderError::Unsupported`] when the
    /// collection name is empty.
    pub fn new(
        deps: &StateReaderDependencies<C, B>,
        subsystem: SubsystemName,
        descriptor: D,
    ) -> Result<Self, StateReaderError> {
        Self::with_refresh_interval(deps, subsystem, descriptor, DEFAULT_REFRESH_INTERVAL)
    }

    /// [`Self::new`] with an explicit refresh cadence — the tests drive it to
    /// [`Duration::ZERO`] so every operation refreshes the snapshot.
    pub(super) fn with_refresh_interval(
        deps: &StateReaderDependencies<C, B>,
        subsystem: SubsystemName,
        descriptor: D,
        refresh_interval: Duration,
    ) -> Result<Self, StateReaderError> {
        let collection = descriptor.collection_def();
        let read_cache_ttl = collection.read_cache.resolve(deps.default_read_cache_ttl());
        validate_read_cache(read_cache_ttl)?;
        let def = ReaderCollectionDef::new(collection, read_cache_ttl);
        let name =
            StateName::try_new(descriptor.name()).map_err(|_| StateReaderError::Unsupported {
                reason: "collection name is empty",
            })?;
        let publication = deps.publications().snapshot(
            &subsystem,
            descriptor.state_type(),
            &name,
            &descriptor.structural_identity(),
            refresh_interval,
        );
        Ok(Self {
            context: ReaderContext::new(deps, def, descriptor.state_type(), name),
            descriptor,
            subsystem,
            clock: deps.cache().clock(),
            refresh_interval,
            publication,
            #[cfg(test)]
            deps_instance_id: deps.instance_id(),
        })
    }

    async fn bound(&self, key: Key) -> Result<D::Handle<ReadSession<C, B>>, StateReaderError> {
        let session = self.session(key).await?;
        Ok(self.descriptor.bind(&session)?)
    }

    /// Builds a per-operation [`ReadSession`] over the current snapshot, with a
    /// fresh source pin. Rejects an empty key first: an empty or NULL key has
    /// no deterministic partition to route to.
    pub(crate) async fn session(&self, key: Key) -> Result<ReadSession<C, B>, StateReaderError> {
        require_key(&key)?;
        let snapshot = self.snapshot().await?;
        Ok(ReadSession::new(self.context.clone(), snapshot, key))
    }
}

/// Rejects an empty key. Every read checks the key first, even a query that
/// selects nothing.
fn require_key(key: &Key) -> Result<(), StateReaderError> {
    if key.is_empty() {
        return Err(StateReaderError::EmptyKey);
    }
    Ok(())
}

/// Rejects a degenerate read-cache TTL. A zero TTL would make every entry born
/// stale, so it fails `Permanent` at construction. Sub-millisecond TTLs are
/// supported: age is measured against a nanosecond-resolution monotonic clock.
fn validate_read_cache(ttl: Option<Duration>) -> Result<(), StateReaderError> {
    if let Some(ttl) = ttl
        && ttl.is_zero()
    {
        return Err(StateReaderError::InvalidReadCache {
            reason: "cache ttl is zero",
        });
    }
    Ok(())
}

impl<T, C, B> StateReader<ValueDescriptor<T>, C, B>
where
    C: Codec,
    B: ReaderBackend<C>,
    C::Payload: Clone,
    T: CellType<Key = UnitKey>,
{
    /// Reads and resolves the committed value for `key` (`None` when absent).
    ///
    /// # Errors
    ///
    /// Any [`StateReaderError`]: an acquisition or identity failure, an empty
    /// key, or a store or decode failure from the bound handle.
    pub async fn get<K: Into<Key>>(&self, key: K) -> Result<Option<ResolvedOf<T>>, StateReaderError>
    where
        for<'s> ContextOf<'s, T>: FromSession<'s, ReadSession<C, B>>,
    {
        let handle = self.bound(key.into()).await?;
        handle.get().await.map_err(|e| StateReaderError::store(&e))
    }

    /// Reports whether a committed value exists for `key` without decoding it.
    ///
    /// # Errors
    ///
    /// Any [`StateReaderError`]: an acquisition or identity failure, an empty
    /// key, or a store failure from the bound handle.
    pub async fn contains<K: Into<Key>>(&self, key: K) -> Result<bool, StateReaderError> {
        let handle = self.bound(key.into()).await?;
        handle
            .contains()
            .await
            .map_err(|e| StateReaderError::store(&e))
    }
}

impl<T, C, B> StateReader<DequeDescriptor<T>, C, B>
where
    C: Codec,
    B: ReaderBackend<C>,
    C::Payload: Clone,
    T: CellType<Key = UnitKey>,
{
    /// Reads and resolves the committed element at front-relative `index`
    /// (`None` when `index >= len`).
    ///
    /// # Errors
    ///
    /// Any [`StateReaderError`]; see [`StateReader::get`](StateReader::get).
    pub async fn get<K: Into<Key>>(
        &self,
        key: K,
        index: usize,
    ) -> Result<Option<ResolvedOf<T>>, StateReaderError>
    where
        for<'s> ContextOf<'s, T>: FromSession<'s, ReadSession<C, B>>,
    {
        let handle = self.bound(key.into()).await?;
        handle
            .get(index)
            .await
            .map_err(|e| StateReaderError::store(&e))
    }

    /// The number of committed live elements under partition `key`.
    ///
    /// # Errors
    ///
    /// Any [`StateReaderError`]; see [`StateReader::get`](StateReader::get).
    pub async fn len<K: Into<Key>>(&self, key: K) -> Result<usize, StateReaderError> {
        let handle = self.bound(key.into()).await?;
        handle.len().await.map_err(|e| StateReaderError::store(&e))
    }

    /// Reports whether the committed deque is empty.
    ///
    /// # Errors
    ///
    /// Any [`StateReaderError`]; see [`StateReader::get`](StateReader::get).
    pub async fn is_empty<K: Into<Key>>(&self, key: K) -> Result<bool, StateReaderError> {
        let handle = self.bound(key.into()).await?;
        handle
            .is_empty()
            .await
            .map_err(|e| StateReaderError::store(&e))
    }

    /// Reads the committed front endpoint without a length read.
    ///
    /// # Errors
    ///
    /// Any [`StateReaderError`]; see [`StateReader::get`](StateReader::get).
    pub async fn peek_front<K: Into<Key>>(
        &self,
        key: K,
    ) -> Result<Option<ResolvedOf<T>>, StateReaderError>
    where
        for<'s> ContextOf<'s, T>: FromSession<'s, ReadSession<C, B>>,
    {
        let handle = self.bound(key.into()).await?;
        handle
            .peek_front()
            .await
            .map_err(|e| StateReaderError::store(&e))
    }

    /// Reads the committed back endpoint without a length read.
    ///
    /// # Errors
    ///
    /// Any [`StateReaderError`]; see [`StateReader::get`](StateReader::get).
    pub async fn peek_back<K: Into<Key>>(
        &self,
        key: K,
    ) -> Result<Option<ResolvedOf<T>>, StateReaderError>
    where
        for<'s> ContextOf<'s, T>: FromSession<'s, ReadSession<C, B>>,
    {
        let handle = self.bound(key.into()).await?;
        handle
            .peek_back()
            .await
            .map_err(|e| StateReaderError::store(&e))
    }

    /// Builds a query over committed elements, in front-to-back order.
    /// The stream borrows the reader. Its first poll acquires a session.
    /// A query that selects no position acquires no session. Acquisition and
    /// read errors appear as stream items.
    pub fn values<K: Into<Key>>(
        &self,
        key: K,
    ) -> DequeRead<
        impl ReadSource<
            Query = DequeQuery,
            Output: Stream<Item = Result<ResolvedOf<T>, StateReaderError>> + Send,
        > + Clone
        + use<'_, K, T, C, B>,
    >
    where
        for<'s> ContextOf<'s, T>: FromSession<'s, ReadSession<C, B>>,
    {
        let key = key.into();
        ReadQuery::new(DequeQuery::new(), move |query: DequeQuery| {
            async_stream::try_stream! {
                require_key(&key)?;
                if !query.positions().is_empty() {
                    let handle = self.bound(key).await?;
                    let inner = handle.values().with_query(query).stream();
                    futures::pin_mut!(inner);
                    while let Some(item) = cooperative(inner.next()).await {
                        yield item.map_err(|error| StateReaderError::store(&error))?;
                    }
                }
            }
        })
    }
}

#[cfg(test)]
impl<D, C, B> StateReader<D, C, B>
where
    D: StateDescriptor,
    C: Codec,
    B: ReaderBackend<C>,
{
    /// A reader that refreshes its snapshot on every operation — the
    /// deterministic driver for the acquisition/refresh property tests.
    pub(crate) fn new_eager(
        deps: &StateReaderDependencies<C, B>,
        subsystem: SubsystemName,
        descriptor: D,
    ) -> Result<Self, StateReaderError> {
        Self::with_refresh_interval(deps, subsystem, descriptor, Duration::ZERO)
    }

    /// The source bundle's construction id (see
    /// [`StateReaderDependencies::instance_id`]).
    pub(crate) fn deps_instance_id(&self) -> u64 {
        self.deps_instance_id
    }
}
