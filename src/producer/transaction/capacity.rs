//! The capacity of one client for transactional records that wait for the
//! end of their transaction.

use super::SendError;
use crate::batch::Record;
use std::sync::Arc;
use thiserror::Error;
use tokio::sync::{AcquireError, OwnedSemaphorePermit, Semaphore};

/// The records and bytes that the transactions of one client can hold.
///
/// A batch reserves both counts together before it requests a producer, so a
/// lease never waits for queue space. The reservation stays with the lease
/// until Kafka ends its transaction, by commit or by abort. This count is
/// separate from the buffers of librdkafka.
pub(super) struct Capacity {
    records: Arc<Semaphore>,
    bytes: Arc<Semaphore>,
    limit: Weight,
}

/// The capacity that one batch holds, and the part of it that no send used.
pub(crate) struct Reservation {
    _permits: (OwnedSemaphorePermit, OwnedSemaphorePermit),
    unused: Weight,
}

/// The records and bytes of a batch.
///
/// It counts each record, an excise as one. Its bytes are the key, the
/// value, and the identity, before compression.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Weight {
    pub(crate) records: usize,
    pub(crate) bytes: usize,
}

impl Capacity {
    /// Capacity for the records and bytes of `limit`.
    pub(super) fn new(limit: Weight) -> Self {
        Self {
            records: Arc::new(Semaphore::new(limit.records)),
            bytes: Arc::new(Semaphore::new(limit.bytes)),
            limit,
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
        let weight = Weight::of(records);
        if !weight.fits(self.limit) {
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
            _permits: (records, bytes),
            unused: weight,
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
        let weight = Weight::of(records);
        if !weight.fits(self.unused) {
            return Err(SendError::Unreserved);
        }
        self.unused = Weight {
            records: self.unused.records - weight.records,
            bytes: self.unused.bytes - weight.bytes,
        };
        Ok(())
    }
}

impl Weight {
    /// The weight of `records`.
    pub(super) fn of(records: &[Record]) -> Self {
        let bytes = records
            .iter()
            .map(|record| {
                record.key.len()
                    + record.payload.as_ref().map_or(0, |payload| payload.len())
                    + record.id.as_str().len()
            })
            .sum();
        Self {
            records: records.len(),
            bytes,
        }
    }

    /// Whether both counts are at most those of `limit`.
    fn fits(self, limit: Self) -> bool {
        self.records <= limit.records && self.bytes <= limit.bytes
    }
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
