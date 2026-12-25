//! The segment rows of the `pending_sends` table.
//!
//! Each source partition has at most one segment row. Its
//! `recovery_data` column holds the encoded [`Decision`] of the partition, or
//! empty bytes when the partition is idle. A missing row is also idle. Only the
//! owner of the partition reads or writes it, through one [`DecisionWriter`].
//! The memory store and the Cassandra store share this contract.

use super::limits::Limits;
use super::{Decision, DecodeError, SegmentKey};
use crate::error::{ClassifyError, ErrorCategory, RetryAlert, log_at};
use crate::state::retry::DURABILITY_RETRY_DELAY;
use bytes::Bytes;
use std::error::Error;
use std::future::Future;
use thiserror::Error;
use tokio::time::sleep;

mod cassandra;
mod memory;
#[cfg(test)]
mod tests;

pub(crate) use cassandra::CassandraDecisionStore;
pub(crate) use memory::MemoryDecisionStore;

/// The storage of segment rows. Each row holds the decision of one segment.
pub(crate) trait DecisionStore: Send + Sync + 'static {
    /// The error of a store operation.
    type Error: ClassifyError + Error + Send + Sync + 'static;

    /// Reads the row at `key`.
    fn read(&self, key: SegmentKey) -> impl Future<Output = Result<Stored, Self::Error>> + Send;

    /// Overwrites the recovery data of the row at `key`.
    fn write(
        &self,
        key: SegmentKey,
        pending: Bytes,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;
}

/// A segment row as the store holds it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Stored {
    /// The row does not exist.
    Missing,
    /// The row exists, and its recovery data is null. Only Cassandra can hold
    /// a null value.
    Null,
    /// The recovery data of the row.
    Value(Bytes),
}

/// The pending work of a segment.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Pending {
    /// The segment has no row: no owner saved a decision, or the row expired.
    Absent,
    /// The row is empty: the partition has no decided batch.
    Idle,
    /// The owner must finish this batch. It is boxed, because a decision
    /// keeps one run inline.
    Decided(Box<Decision>),
}

/// The bytes of one write of a segment row: an encoded decision, or empty
/// bytes that clear it. Each retry of a write sends these bytes again.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Update(Bytes);

/// The only writer of one segment row while its owner holds the partition.
///
/// **Invariant:** at most one write of the row is in flight, and a later
/// write starts only after an earlier one succeeded. [`Self::write`] takes
/// the writer and returns it only after a success. An uncertain outcome
/// repeats the same bytes. When shutdown or a dropped future stops a write,
/// the writer is gone, so the owner cannot write again. Its partition must
/// stop, and the next owner reads the row with [`Self::open`].
#[derive(Debug)]
pub(crate) struct DecisionWriter<S> {
    store: S,
    key: SegmentKey,
}

impl Update {
    /// The write that clears the row: the partition is idle.
    pub(crate) const CLEAR: Self = Self(Bytes::new());

    /// The write that saves `decision`, a new decision or a replacement.
    pub(crate) fn decide(decision: &Decision) -> Self {
        Self(decision.encode())
    }
}

impl<S: DecisionStore> DecisionWriter<S> {
    /// Reads the row of a segment that sends transactionally, once, when the
    /// owner takes the partition. `limits` are the limits of the client.
    ///
    /// # Errors
    ///
    /// Returns [`OpenError`] when the read fails, or when the row is
    /// corrupt, in an unsupported format, or over `limits`.
    pub(crate) async fn open(
        store: S,
        key: SegmentKey,
        limits: Limits,
    ) -> Result<(Self, Pending), OpenError<S::Error>> {
        let stored = store.read(key).await.map_err(OpenError::Store)?;
        let pending = pending(stored, limits)?;
        Ok((Self { store, key }, pending))
    }

    /// Writes `update`, and repeats the same bytes every second after each
    /// failure, of any category, until one write succeeds.
    ///
    /// # Errors
    ///
    /// Returns [`Unresolved`] when shutdown stops the write. Its outcome is
    /// then unknown.
    pub(crate) async fn write(
        self,
        update: Update,
        alert: &RetryAlert,
        shutdown: impl Fn() -> bool,
    ) -> Result<Self, Unresolved> {
        loop {
            if shutdown() {
                return Err(Unresolved(self.key));
            }
            let Err(error) = self.store.write(self.key, update.0.clone()).await else {
                return Ok(self);
            };
            log_at!(
                alert.level(error.classify_error()),
                segment = %self.key.0,
                "Prosody cannot write the pending sends row of a partition: {error:#}. Prosody \
                 retries every second, and later events of the partition wait. If this \
                 continues, check the health of the Cassandra cluster.",
            );
            sleep(DURABILITY_RETRY_DELAY).await;
        }
    }
}

/// The pending work that `stored` holds under `limits`.
fn pending<E>(stored: Stored, limits: Limits) -> Result<Pending, OpenError<E>> {
    match stored {
        Stored::Missing => Ok(Pending::Absent),
        Stored::Null => Err(OpenError::Null),
        Stored::Value(bytes) if bytes.is_empty() => Ok(Pending::Idle),
        Stored::Value(bytes) => Ok(Pending::Decided(Box::new(Decision::decode(bytes, limits)?))),
    }
}

/// A failed read of a segment row.
#[derive(Debug, Error)]
pub(crate) enum OpenError<E> {
    /// The row exists, and its recovery data is null.
    #[error("the segment row has no recovery data")]
    Null,
    /// The row does not hold a decision that this release can read.
    #[error(transparent)]
    Decode(#[from] DecodeError),
    /// The store failed.
    #[error(transparent)]
    Store(E),
}

/// Shutdown stopped a write of a segment row, so its outcome is unknown.
#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
#[error("shutdown stopped a write of segment {0:?}, so its outcome is unknown")]
pub(crate) struct Unresolved(SegmentKey);

impl<E: ClassifyError> ClassifyError for OpenError<E> {
    fn classify_error(&self) -> ErrorCategory {
        match self {
            Self::Null => ErrorCategory::Permanent,
            Self::Decode(error) => error.classify_error(),
            Self::Store(error) => error.classify_error(),
        }
    }
}
