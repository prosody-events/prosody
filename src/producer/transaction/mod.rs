//! Transactional producers: one lazy pool for each client, and a lease that
//! owns one producer for one transaction.
//!
//! The ordinary producer stays separate. No transactional failure falls back
//! to an ordinary send.

mod capacity;
mod idle;
mod lease;
mod member;
mod outgoing;

#[cfg(test)]
mod tests;

use crate::batch::Record;
use crate::decision::limits::Budget;
use crate::error::Release;
use crate::loader::RawRecord;
use crate::{Offset, Partition, Topic};
use capacity::Capacity;
pub(crate) use capacity::{CapacityError, Reservation};
use deadpool::managed::{BuildError, Pool, PoolError, QueueMode};
#[cfg(test)]
pub(crate) use lease::Failure;
use lease::Held;
pub(crate) use lease::Lease;
pub(crate) use member::{Factory, FactoryError, KafkaFactory, Member};
use member::{Members, run_blocking};
pub(crate) use outgoing::Outgoing;
use rdkafka::error::KafkaError;
use std::num::NonZeroU16;
use std::sync::Arc;
#[cfg(test)]
use std::sync::atomic::Ordering;
use std::time::{Duration, SystemTimeError};
use thiserror::Error;
use tokio::select;
use tokio::spawn;
use tokio::sync::Mutex;
use tokio::task::spawn_blocking;
use tokio_util::sync::{CancellationToken, DropGuard};

/// The settings of the transactional producers of one client.
#[derive(Clone, Copy, Debug)]
pub(crate) struct TransactionConfiguration {
    /// The most transactions that the client runs at once: the most
    /// producers in the pool. It never enables transactions.
    pub(crate) max_concurrent_transactions: NonZeroU16,

    /// The transaction timeout of each producer. librdkafka derives the
    /// expiry of a record from it. It also bounds the retries of a commit or
    /// an abort.
    pub(crate) timeout: Duration,

    /// The most records and bytes that the transactions of the client hold at
    /// once. Production uses [`Limits::queue`](crate::decision::limits::Limits::queue).
    pub(crate) capacity: Budget,
}

/// The ownership of one source partition.
pub(crate) trait Ownership: Send + Sync {
    /// Whether the client still owns the partition.
    fn owned(&self) -> bool;

    /// Completes when the client loses the partition.
    fn revoked(&self) -> impl Future<Output = ()> + Send;

    /// The release that ended the ownership. `None` while the client owns the
    /// partition, and after a failure ended the ownership.
    fn released(&self) -> Option<Release>;

    /// Gives up the partition after a failure. Returns whether the client still owned it.
    fn relinquish(&self) -> bool;

    /// Keeps this client from starting its next assignment of the partition
    /// before `work` ends. The client tracks each decision write of a batch
    /// task, and the actor that owns the timers of the partition.
    fn track<W: Future + Send>(
        &self,
        work: W,
    ) -> impl Future<Output = W::Output> + Send + use<Self, W>;
}

/// The transactional producers of one client.
///
/// A lazy pool holds them. It starts empty, and creates a producer only when
/// a request finds no idle one and the pool has room. It lends the most
/// recently returned producer first, so the others can expire after a burst.
/// A task removes each producer that stays idle for five minutes, so the pool
/// can shrink to zero. Dropping the value stops that task and closes the pool.
pub(crate) struct Transactions<F: Factory> {
    pool: Pool<Members<F>>,
    capacity: Arc<Capacity>,
    /// The transaction timeout of each producer.
    timeout: Duration,
    _release: DropGuard,
}

/// The transaction requests of one source partition. It allows one request
/// at a time.
pub(crate) struct Requester<F: Factory, O> {
    pool: Pool<Members<F>>,
    owner: O,
    request: Arc<Mutex<()>>,
    timeout: Duration,
}

/// The validated place of one delivered record.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(crate) struct Coordinates {
    topic: Topic,
    /// Never negative.
    partition: Partition,
    /// Never negative.
    offset: Offset,
}

impl<F: Factory> Transactions<F> {
    /// An empty pool of the members that `factory` creates.
    ///
    /// # Errors
    ///
    /// Returns an error if deadpool rejects the pool settings.
    pub(crate) fn new(factory: F, config: TransactionConfiguration) -> Result<Self, BuildError> {
        let capacity = Arc::new(Capacity::new(
            config.capacity,
            factory.source_system().into(),
        ));
        let size = config.max_concurrent_transactions.get().into();
        let stop = CancellationToken::new();
        let pool = Pool::builder(Members::new(factory, size, stop.clone()))
            .max_size(size)
            .queue_mode(QueueMode::Lifo)
            .build()?;
        spawn(idle::release(pool.clone(), capacity.clone(), stop.clone()));
        Ok(Self {
            pool,
            capacity,
            timeout: config.timeout,
            _release: stop.drop_guard(),
        })
    }

    /// Reserves client capacity for `records`, the outputs of one run. It
    /// waits until the capacity is free.
    ///
    /// Reserve each run before [`Requester::begin`], so a lease never waits
    /// for queue space. After checkout, join each reservation of the
    /// batch with [`Lease::join`].
    ///
    /// # Errors
    ///
    /// Returns an error when the records exceed the whole capacity, or after
    /// the client stops.
    pub(crate) async fn reserve(&self, records: &[Record]) -> Result<Reservation, CapacityError> {
        self.capacity.reserve(records).await
    }

    /// Reserves client capacity for `records`, the aborted records of a
    /// decided batch that recovery sends again, as [`Self::reserve`] does.
    ///
    /// # Errors
    ///
    /// Returns an error when the records exceed the whole capacity, or after
    /// the client stops.
    pub(crate) async fn reserve_raw(
        &self,
        records: &[RawRecord],
    ) -> Result<Reservation, CapacityError> {
        self.capacity.reserve(records).await
    }

    /// Waits until no reservation holds client capacity. Returns `false`
    /// after the client stops.
    #[cfg(test)]
    pub(crate) async fn idle(&self) -> bool {
        self.capacity.idle().await
    }

    /// The count of the reservations that started, for tests.
    #[cfg(test)]
    pub(crate) fn reservations(&self) -> usize {
        self.capacity.reservations.load(Ordering::SeqCst)
    }

    /// Waits until `count` reservations found too little free capacity and
    /// waited for it, for tests. Returns `false` if the count can no longer
    /// change.
    #[cfg(test)]
    pub(crate) async fn waited(&self, count: usize) -> bool {
        let mut waits = self.capacity.waits.subscribe();
        waits.wait_for(|waits| *waits >= count).await.is_ok()
    }

    /// The requests of the source partition that `owner` tracks.
    pub(crate) fn requester<O: Ownership>(&self, owner: O) -> Requester<F, O> {
        Requester {
            pool: self.pool.clone(),
            owner,
            request: Arc::default(),
            timeout: self.timeout,
        }
    }
}

impl<F: Factory, O: Ownership> Requester<F, O> {
    /// Leases a producer, and begins a transaction on it for the records of
    /// `reservation`.
    ///
    /// A coordinator calls [`Reservation::for_checkout`] on the first
    /// reservation. After checkout, it selects the runs that are ready
    /// and joins their reservations with [`Lease::join`].
    ///
    /// It waits for the earlier request of the partition to end, then for a
    /// free producer. It stops when the client loses the partition, and it
    /// checks ownership again after checkout.
    ///
    /// A caller that stops its wait releases the reservation and the request
    /// at once. A producer that the checkout created or began then closes on
    /// a blocking thread.
    ///
    /// # Errors
    ///
    /// Returns [`LeaseError::Revoked`] when the client lost the partition, and
    /// otherwise the failure of the pool or of the begin.
    pub(crate) async fn begin(&self, reservation: Reservation) -> Result<Lease<F>, LeaseError> {
        select! {
            biased;
            () = self.owner.revoked() => Err(LeaseError::Revoked),
            lease = self.checkout(reservation) => lease,
        }
    }

    async fn checkout(&self, reservation: Reservation) -> Result<Lease<F>, LeaseError> {
        let request = self.request.clone().lock_owned().await;
        let (slot, member) = loop {
            let mut slot = self.pool.get().await?;
            if !self.owner.owned() {
                // A closed pool drops a returned producer in place, which can
                // block.
                drop(spawn_blocking(move || drop(slot)).await);
                return Err(LeaseError::Revoked);
            }
            // Recycling rejects an empty slot, so this always holds a member.
            if let Some(member) = slot.take() {
                break (slot, member);
            }
        };

        // A failed or abandoned begin drops the member before its slot, on a
        // blocking thread. So the permit of the slot returns only after the
        // producer has closed.
        let (member, slot) = run_blocking(move || match member.begin() {
            Ok(()) => Ok((member, slot)),
            Err(error) => {
                drop(member);
                drop(slot);
                Err(error)
            }
        })
        .await?;
        Ok(Lease::new(Held {
            member,
            slot,
            reservation,
            request,
            timeout: self.timeout,
            stop: self.pool.manager().stop.clone(),
        }))
    }
}

impl Coordinates {
    /// The coordinates of a record that the broker confirmed.
    ///
    /// # Errors
    ///
    /// Returns [`SendError::Invalid`] when the partition or the offset is
    /// negative.
    pub(crate) fn new(
        topic: Topic,
        partition: Partition,
        offset: Offset,
    ) -> Result<Self, SendError> {
        if partition < 0_i32 || offset < 0_i64 {
            return Err(SendError::Invalid { partition, offset });
        }
        Ok(Self {
            topic,
            partition,
            offset,
        })
    }

    /// The topic of the record.
    #[cfg(test)]
    pub(crate) fn topic(&self) -> Topic {
        self.topic
    }

    /// The partition of the record.
    pub(crate) fn partition(&self) -> Partition {
        self.partition
    }

    /// The offset of the record.
    pub(crate) fn offset(&self) -> Offset {
        self.offset
    }
}

/// A failed request for a lease.
#[derive(Debug, Error)]
pub(crate) enum LeaseError {
    /// The client lost the source partition.
    #[error("the client lost the source partition")]
    Revoked,

    /// The pool has no producer to lend.
    #[error("no transactional producer is available: {0:#}")]
    Pool(#[from] PoolError<KafkaError>),

    /// The transaction did not begin.
    #[error("failed to begin a transaction: {0:#}")]
    Begin(#[from] KafkaError),
}

/// A failed transactional send.
#[derive(Debug, Error)]
pub(crate) enum SendError {
    /// Kafka did not accept or deliver a record.
    #[error("Kafka error: {0:#}")]
    Kafka(#[from] KafkaError),

    /// The record has no timestamp, because the clock is before the epoch.
    #[error("failed to set timestamp: {0:#}")]
    Clock(#[from] SystemTimeError),

    /// The broker confirmed a record at an invalid place.
    #[error("Kafka confirmed a record at partition {partition}, offset {offset}")]
    Invalid {
        /// The partition of the confirmation.
        partition: Partition,
        /// The offset of the confirmation.
        offset: Offset,
    },

    /// The records do not fit in the rest of the reservation of the lease.
    #[error("the records exceed the reservation of the transaction")]
    Unreserved,
}

/// A transaction that did not end as requested.
#[derive(Debug, Error)]
pub(crate) enum TransactionError {
    /// Kafka aborted the transaction in place of the commit. A
    /// `read_committed` reader never sees its records. The producer returned
    /// to the pool.
    #[error("Kafka aborted the transaction: {0:#}")]
    Aborted(KafkaError),

    /// The outcome of the transaction is unknown. The pool discarded the
    /// producer.
    #[error("the outcome of the transaction is unknown: {0:#}")]
    Unresolved(KafkaError),
}
