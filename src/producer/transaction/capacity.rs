//! The capacity of one client for transactional records that wait for the
//! end of their transaction.

use super::{Outgoing, SendError};
use crate::batch::check_call;
use crate::decision::limits::Budget;
use smallvec::{SmallVec, smallvec};
use std::sync::Arc;
#[cfg(test)]
use std::sync::atomic::{AtomicUsize, Ordering};
use thiserror::Error;
#[cfg(test)]
use tokio::sync::watch;
use tokio::sync::{AcquireError, OwnedSemaphorePermit, Semaphore};

/// The reservations that one reservation holds without a heap allocation.
/// Most transactions join a few runs.
const INLINE: usize = 4;

/// The records and bytes that the transactions of one client can hold.
///
/// Each run reserves both counts together before its batch requests a
/// producer, so a lease never waits for queue space. The reservation stays
/// with the lease until Kafka ends its transaction, by commit or by abort. This
/// count is separate from the buffers of librdkafka.
pub(super) struct Capacity {
    records: Arc<Semaphore>,
    bytes: Arc<Semaphore>,
    limit: Budget,
    /// The source system of the client, which each record carries in a
    /// header.
    source_system: Arc<str>,
    /// The count of the calls to [`Self::reserve`]. Tests read it to prove
    /// that a refusal comes before any reservation.
    #[cfg(test)]
    pub(super) reservations: AtomicUsize,
    /// The count of the reservations that found too little free capacity
    /// and waited. Tests wait for it to see a reservation wait.
    #[cfg(test)]
    pub(super) waits: watch::Sender<usize>,
}

/// The capacity that the runs of one transaction hold, and the part of it
/// that no send used.
///
/// It keeps the permits of each reservation that joined it until it drops.
/// So the capacity of every joined run stays reserved until the transaction
/// ends. The unused part never exceeds the capacity that the permits hold.
///
/// A join never waits and cannot fail. Do not merge the permits: tokio
/// panics when they come from different semaphores.
pub(crate) struct Reservation {
    /// The record and byte permits of each joined reservation. They release
    /// when the reservation drops.
    _permits: SmallVec<[(OwnedSemaphorePermit, OwnedSemaphorePermit); INLINE]>,
    unused: Budget,
    /// The source system of the client that reserved it.
    source_system: Arc<str>,
}

impl Capacity {
    /// Capacity for the records and bytes of `limit`, for the records of
    /// `source_system`.
    pub(super) fn new(limit: Budget, source_system: Arc<str>) -> Self {
        Self {
            records: Arc::new(Semaphore::new(limit.records)),
            bytes: Arc::new(Semaphore::new(limit.bytes)),
            limit,
            source_system,
            #[cfg(test)]
            reservations: AtomicUsize::new(0),
            #[cfg(test)]
            waits: watch::Sender::new(0),
        }
    }

    /// Reserves the capacity of `records`. It waits until the capacity is
    /// free.
    ///
    /// Every reservation takes the records first and the bytes second, so two
    /// reservations never wait for each other.
    ///
    /// # Errors
    ///
    /// Returns [`CapacityError::Exceeded`] when the batch is larger than the
    /// whole capacity, and [`CapacityError::Closed`] after the client stops.
    pub(super) async fn reserve<R: Outgoing>(
        &self,
        records: &[R],
    ) -> Result<Reservation, CapacityError> {
        #[cfg(test)]
        self.reservations.fetch_add(1, Ordering::SeqCst);
        let weight = weight(records, &self.source_system);
        if !fits(weight, self.limit) {
            return Err(CapacityError::Exceeded);
        }
        #[cfg(test)]
        if self.records.available_permits() < weight.records
            || self.bytes.available_permits() < weight.bytes
        {
            self.waits.send_modify(|waits| *waits += 1);
        }
        let permits = |count: usize| u32::try_from(count).map_err(|_| CapacityError::Exceeded);
        let records = self
            .records
            .clone()
            .acquire_many_owned(permits(weight.records)?)
            .await?;
        let bytes = self
            .bytes
            .clone()
            .acquire_many_owned(permits(weight.bytes)?)
            .await?;
        Ok(Reservation {
            _permits: smallvec![(records, bytes)],
            unused: weight,
            source_system: self.source_system.clone(),
        })
    }

    /// Waits until no reservation holds any capacity. Returns `false` after
    /// the client stops.
    #[cfg(test)]
    pub(super) async fn idle(&self) -> bool {
        let (Ok(records), Ok(bytes)) = (
            u32::try_from(self.limit.records),
            u32::try_from(self.limit.bytes),
        ) else {
            return false;
        };
        let records = self.records.acquire_many(records).await;
        records.is_ok() && self.bytes.acquire_many(bytes).await.is_ok()
    }

    /// Stops each waiting and later reservation.
    pub(super) fn close(&self) {
        self.records.close();
        self.bytes.close();
    }
}

impl Reservation {
    /// Start checkout for a batch with a reservation. Each member keeps
    /// its own permits until checkout ends, so each can cancel independently.
    /// This reservation permits no sends until the batch joins its members.
    pub(crate) fn for_checkout(&self) -> Self {
        Self {
            _permits: SmallVec::new(),
            unused: Budget {
                records: 0,
                bytes: 0,
            },
            source_system: self.source_system.clone(),
        }
    }

    /// Takes the capacity of `records` from the unused part.
    ///
    /// # Errors
    ///
    /// Returns [`SendError::Unreserved`] when the records do not fit in the
    /// unused part. The reservation then stays the same.
    pub(super) fn consume<'r, R: Outgoing + 'r>(
        &mut self,
        records: impl IntoIterator<Item = &'r R>,
    ) -> Result<(), SendError> {
        let weight = weight(records, &self.source_system);
        if !fits(weight, self.unused) {
            return Err(SendError::Unreserved);
        }
        self.unused = Budget {
            records: self.unused.records - weight.records,
            bytes: self.unused.bytes - weight.bytes,
        };
        Ok(())
    }

    /// The records and bytes that no send used yet. Before the first send,
    /// this is the measure of the reserved records.
    pub(crate) fn budget(&self) -> Budget {
        self.unused
    }

    /// Adds `other` to this reservation: its permits, and its unused part.
    pub(super) fn join(&mut self, other: Self) {
        let Self {
            _permits: permits,
            unused,
            ..
        } = self;
        let Self {
            _permits: joined,
            unused: added,
            ..
        } = other;
        permits.extend(joined);
        *unused = Budget {
            records: unused.records + added.records,
            bytes: unused.bytes + added.bytes,
        };
    }
}

/// The budget of `records`. Its bytes are those of [`Outgoing::size`].
fn weight<'r, R: Outgoing + 'r>(
    records: impl IntoIterator<Item = &'r R>,
    source_system: &str,
) -> Budget {
    records.into_iter().fold(
        Budget {
            records: 0,
            bytes: 0,
        },
        |budget, record| Budget {
            records: budget.records + 1,
            bytes: budget.bytes + record.size(source_system),
        },
    )
}

/// Whether both counts of `budget` are at most those of `limit`. A
/// reservation counts no destinations.
fn fits(budget: Budget, limit: Budget) -> bool {
    check_call(limit.into(), budget.records, budget.bytes, 0).is_ok()
}

/// A failed reservation.
#[derive(Debug, Error)]
pub(crate) enum CapacityError {
    /// The batch is larger than the whole capacity of the client.
    #[error("the batch is larger than the transactional capacity of the client")]
    Exceeded,

    /// The client stopped.
    #[error("the client stopped")]
    Closed(#[from] AcquireError),
}
