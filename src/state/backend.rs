//! Bundles the partition stores and admission checks behind one type parameter.
//! The module remains private because these dependencies serve framework code.

use super::store::CellStore;
use crate::Key;
use crate::consumer::middleware::deduplication::DeduplicationStore;
use crate::consumer::partition::Assignment;
use crate::coordinator::Transactional;
use crate::error::ClassifyError;
use crate::state::descriptor_identity::DescriptorIdentityStore;
use crate::state::memory::{MemoryDescriptorIdentityStore, MemoryPublicationStore};
use crate::state::publication::PublicationStore;
use crate::state::publisher::Routes;
use crate::timers::{TimerManager, store::TriggerStore};
use crate::{Partition, Topic};
use std::convert::Infallible;
use std::error::Error;
use std::future::{Future, ready};

/// Bundles partition dependencies behind one type parameter.
/// This trait exists for type-parameter compression across managers and
/// sessions.
pub trait StateBackend: Send + Sync + 'static {
    /// The shared message dedup store.
    type Dedup: DeduplicationStore;

    /// The shared descriptor-identity control-plane store, validated eagerly
    /// at acquisition. It is decoupled from the cell data store — the cell
    /// store does **not** implement [`DescriptorIdentityStore`].
    type Identity: DescriptorIdentityStore;

    /// The one uniform durable cell store (`Cached<CassandraStore>` in
    /// production, `MemoryCellStore` in tests). The session wraps it in the
    /// per-event dirty `Overlay`.
    type Cell: CellStore;
    /// Returns the shared message dedup store.
    fn dedup(&self) -> Self::Dedup;

    /// The assignment admission proof store.
    type Checks: AdmissionChecks;

    /// Returns the assignment admission proof store.
    fn checks(&self) -> Self::Checks;

    /// The shared descriptor-identity store.
    fn identity(&self) -> Self::Identity;

    /// The uniform durable cell store.
    fn cell(&self) -> Self::Cell;

    /// The store of the routing rows for published collections.
    type Publications: PublicationStore;

    /// The routing rows of the process.
    fn routes(&self) -> Routes<Self::Publications>;

    /// The transactional sends of the partition. `()` never sends
    /// transactionally.
    type Transactional: Transactional;

    /// Returns the transactional sends of the partition.
    fn transactional(&self) -> Self::Transactional;
}

/// The one concrete backend every factory mints; [`StateBackend`] projects its
/// store type so callers name only `B`.
#[derive(Clone)]
pub struct PartitionBackend<D, I, C, K, P, T = ()> {
    dedup: D,
    identity: I,
    cell: C,
    checks: K,
    routes: Routes<P>,
    transactional: T,
}

impl<D, I, C, K, P> PartitionBackend<D, I, C, K, P> {
    /// Bundles the stores, admission checks, and routes. The partition never
    /// sends transactionally.
    #[must_use]
    pub(crate) fn new(dedup: D, identity: I, cell: C, checks: K, routes: Routes<P>) -> Self {
        Self {
            dedup,
            identity,
            cell,
            checks,
            routes,
            transactional: (),
        }
    }

    /// The backend whose partition sends through `transactional`.
    #[must_use]
    pub(crate) fn with_transactional<T>(
        self,
        transactional: T,
    ) -> PartitionBackend<D, I, C, K, P, T> {
        let Self {
            dedup,
            identity,
            cell,
            checks,
            routes,
            transactional: (),
        } = self;
        PartitionBackend {
            dedup,
            identity,
            cell,
            checks,
            routes,
            transactional,
        }
    }
}

impl<D, I, C, K, P, T> StateBackend for PartitionBackend<D, I, C, K, P, T>
where
    D: DeduplicationStore,
    I: DescriptorIdentityStore + Clone,
    C: CellStore,
    K: AdmissionChecks,
    P: PublicationStore,
    T: Transactional,
{
    type Cell = C;
    type Checks = K;
    type Dedup = D;
    type Identity = I;
    type Publications = P;
    type Transactional = T;

    fn transactional(&self) -> T {
        self.transactional.clone()
    }

    fn dedup(&self) -> D {
        self.dedup.clone()
    }

    fn checks(&self) -> K {
        self.checks.clone()
    }

    fn identity(&self) -> I {
        self.identity.clone()
    }

    fn cell(&self) -> C {
        self.cell.clone()
    }

    fn routes(&self) -> Routes<P> {
        self.routes.clone()
    }
}

/// Creates the keyed-state dependencies for each partition assignment.
/// Its stores live until partition revocation.
pub trait StateBackendFactory<T>: Clone + Send + Sync + 'static {
    /// The per-partition backend bundle this factory mints.
    type Backend: StateBackend;

    /// Offers a recovered partition to the query handler, when configured.
    fn start_queries(
        &self,
        _cells: &<Self::Backend as StateBackend>::Cell,
        _topic: Topic,
        _partition: Partition,
        _timers: &TimerManager<T>,
        _assignment: &Assignment,
    ) -> impl Future<Output = ()> + Send
    where
        T: TriggerStore,
    {
        ready(())
    }

    /// Creates the backend for the partition without waiting for any I/O.
    /// `assignment` is the lifecycle of the partition.
    fn for_partition(
        &self,
        topic: Topic,
        partition: Partition,
        triggers: T,
        assignment: Assignment,
    ) -> Self::Backend;
}

/// A backend with in-memory identity and publication stores.
///
/// It has no admission checks. `C` can be any cell store, including
/// `CassandraStore`. `T` gives the transactional sends of the partition.
pub(crate) type MemoryBackend<D, C, T = ()> =
    PartitionBackend<D, MemoryDescriptorIdentityStore, C, (), MemoryPublicationStore, T>;

/// Clones shared test stores and routes for each partition.
#[cfg(test)]
#[derive(Clone)]
pub struct SharedStateBackend<S, I, D, P> {
    cell: S,
    identity: I,
    dedup: D,
    routes: Routes<P>,
}

#[cfg(test)]
impl<S, I, D, P> SharedStateBackend<S, I, D, P> {
    /// Creates a backend factory that hands out clones of the supplied parts.
    #[must_use]
    pub fn new(cell: S, identity: I, dedup: D, routes: Routes<P>) -> Self {
        Self {
            cell,
            identity,
            dedup,
            routes,
        }
    }
}

/// Shared test stores do not use the trigger handle.
#[cfg(test)]
impl<S, I, D, P, T> StateBackendFactory<T> for SharedStateBackend<S, I, D, P>
where
    S: CellStore + Clone,
    I: DescriptorIdentityStore + Clone,
    D: DeduplicationStore,
    P: PublicationStore,
{
    type Backend = PartitionBackend<D, I, S, (), P>;

    fn for_partition(
        &self,
        _topic: Topic,
        _partition: Partition,
        _triggers: T,
        _assignment: Assignment,
    ) -> Self::Backend {
        PartitionBackend::new(
            self.dedup.clone(),
            self.identity.clone(),
            self.cell.clone(),
            (),
            self.routes.clone(),
        )
    }
}

/// Stores admission proofs for one partition assignment.
/// A checked key has completed admission, including local repairs for Permanent
/// errors. Each later settle resolves its collections or removes the proof.
/// The attempt stage removes it after a failed stage. A staged result removes
/// it when it restores, when shutdown stops its promote, or when the event
/// abandons. A failed unmark must disable the proof before it returns an error.
pub trait AdmissionChecks: Clone + Send + Sync + 'static {
    /// The classified storage error.
    type Error: ClassifyError + Error + Send + Sync + 'static;

    /// Tests whether admission completed for this key.
    fn contains<'a>(
        &'a self,
        key: &'a Key,
    ) -> impl Future<Output = Result<bool, Self::Error>> + Send + use<'a, Self>;

    /// Records complete admission.
    fn mark<'a>(
        &'a self,
        key: &'a Key,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send + use<'a, Self>;

    /// Removes admission proof before another dispatch can use it.
    fn unmark<'a>(
        &'a self,
        key: &'a Key,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send + use<'a, Self>;
}

/// Memory stores have no assignment keyspace. Each event admits again.
impl AdmissionChecks for () {
    type Error = Infallible;

    fn contains<'a>(
        &'a self,
        _key: &'a Key,
    ) -> impl Future<Output = Result<bool, Self::Error>> + use<'a> {
        ready(Ok(false))
    }

    fn mark<'a>(
        &'a self,
        _key: &'a Key,
    ) -> impl Future<Output = Result<(), Self::Error>> + use<'a> {
        ready(Ok(()))
    }

    fn unmark<'a>(
        &'a self,
        _key: &'a Key,
    ) -> impl Future<Output = Result<(), Self::Error>> + use<'a> {
        ready(Ok(()))
    }
}
