//! The capacity of one client for transactional records that wait for the
//! end of their transaction.

use super::SendError;
use crate::batch::Record;
use crate::decision::limits::Budget;
use smallvec::{SmallVec, smallvec};
use std::sync::Arc;
use thiserror::Error;
use tokio::sync::{AcquireError, OwnedSemaphorePermit, Semaphore};

/// The reservations that one reservation holds without a heap allocation.
/// Most transactions join a few runs.
const INLINE: usize = 4;

/// The least capacity of one client: eight full transactions.
pub(super) const CLIENT: Budget = Budget {
    records: 8_192,
    bytes: 64 * 1024 * 1024,
};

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
    /// The record and byte permits of each joined reservation.
    permits: SmallVec<[(OwnedSemaphorePermit, OwnedSemaphorePermit); INLINE]>,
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
    pub(super) async fn reserve(&self, records: &[Record]) -> Result<Reservation, CapacityError> {
        let weight = weight(records, &self.source_system);
        if !fits(weight, self.limit) {
            return Err(CapacityError::Exceeded);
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
            permits: smallvec![(records, bytes)],
            unused: weight,
            source_system: self.source_system.clone(),
        })
    }

    /// Stops each waiting and later reservation.
    pub(super) fn close(&self) {
        self.records.close();
        self.bytes.close();
    }
}

impl Reservation {
    /// Takes the capacity of `records` from the unused part.
    ///
    /// # Errors
    ///
    /// Returns [`SendError::Unreserved`] when the records do not fit in the
    /// unused part. The reservation then stays the same.
    pub(super) fn consume(&mut self, records: &[Record]) -> Result<(), SendError> {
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

    /// Adds `other` to this reservation: its permits, and its unused part.
    pub(super) fn join(&mut self, other: Self) {
        self.permits.extend(other.permits);
        self.unused = Budget {
            records: self.unused.records + other.unused.records,
            bytes: self.unused.bytes + other.unused.bytes,
        };
    }
}

/// The capacity of a client whose calls send at most `call`: at least
/// [`CLIENT`], and always room for one whole call.
pub(super) fn bound(call: Budget) -> Budget {
    Budget {
        records: call.records.max(CLIENT.records),
        bytes: call.bytes.max(CLIENT.bytes),
    }
}

/// The budget of `records`. Its bytes are those of [`Record::bytes`].
fn weight(records: &[Record], source_system: &str) -> Budget {
    Budget {
        records: records.len(),
        bytes: records
            .iter()
            .map(|record| record.bytes(source_system))
            .sum(),
    }
}

/// Whether both counts of `budget` are at most those of `limit`.
fn fits(budget: Budget, limit: Budget) -> bool {
    budget.records <= limit.records && budget.bytes <= limit.bytes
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
