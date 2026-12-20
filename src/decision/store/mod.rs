//! The segment row of the deduplication table.
//!
//! Each source partition that sends transactionally has one segment row. Its
//! `pending` column holds the encoded [`Decision`] of the partition, or empty
//! bytes when the partition is idle. The row has no TTL. Only the owner of the
//! partition reads or writes it, through one [`DecisionWriter`]. The memory
//! store and the Cassandra store share this contract.

use super::{Decision, DecodeError, EncodeError, SegmentKey};
use crate::error::{ClassifyError, ErrorCategory, RetryAlert};
use crate::state::retry::{Step, retry_until_done};
use bytes::Bytes;
use std::error::Error;
use std::future::Future;
use thiserror::Error;

mod cassandra;
mod memory;
#[cfg(test)]
mod tests;

pub(crate) use cassandra::CassandraDecisionStore;
pub(crate) use memory::MemoryDecisionStore;

/// The durable step that a write repeats.
const WRITE: Step<'static> = Step {
    action: "save the pending batch of a partition",
    key: None,
    collection: None,
    on_rejection: "Later events of the partition wait while Prosody retries every second.",
};

/// The storage of segment rows. Each row holds the decision of one segment.
pub(crate) trait DecisionStore: Send + Sync + 'static {
    /// The error of a store operation.
    type Error: ClassifyError + Error + Send + Sync + 'static;

    /// Reads the `pending` column of the row at `key`, or `None` when the row
    /// does not exist.
    fn read(
        &self,
        key: SegmentKey,
    ) -> impl Future<Output = Result<Option<Bytes>, Self::Error>> + Send;

    /// Overwrites the `pending` column of the row at `key`, with no TTL.
    fn write(
        &self,
        key: SegmentKey,
        pending: Bytes,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;
}

/// The pending work of a segment.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Pending {
    /// The partition has no decided batch.
    Idle,
    /// The owner must finish this batch.
    Decided(Decision),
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
    ///
    /// # Errors
    ///
    /// Returns [`EncodeError`] when the decision exceeds a batch limit.
    pub(crate) fn decide(decision: &Decision) -> Result<Self, EncodeError> {
        decision.encode().map(Self)
    }
}

impl<S: DecisionStore> DecisionWriter<S> {
    /// Reads the row of a segment that sends transactionally, once, when the
    /// owner takes the partition.
    ///
    /// # Errors
    ///
    /// Returns [`OpenError`] when the read fails, or when the row is missing,
    /// corrupt, or in an unsupported format.
    pub(crate) async fn open(
        store: S,
        key: SegmentKey,
    ) -> Result<(Self, Pending), OpenError<S::Error>> {
        let bytes = store.read(key).await.map_err(OpenError::Store)?;
        let bytes = bytes.ok_or(OpenError::Missing)?;
        let pending = if bytes.is_empty() {
            Pending::Idle
        } else {
            Pending::Decided(Decision::decode(bytes)?)
        };
        Ok((Self { store, key }, pending))
    }

    /// Writes an idle row for a segment that starts to send transactionally.
    /// Call it only before the segment version enables the mode, because it
    /// overwrites the row.
    ///
    /// # Errors
    ///
    /// Returns [`Unresolved`] when shutdown stops the write.
    pub(crate) async fn initialize(
        store: S,
        key: SegmentKey,
        alert: &RetryAlert,
        shutdown: impl Fn() -> bool,
    ) -> Result<Self, Unresolved> {
        Self { store, key }
            .write(Update::CLEAR, alert, shutdown)
            .await
    }

    /// Writes `update`, and repeats the same bytes after each failure until
    /// one write succeeds.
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
        let write = || self.store.write(self.key, update.0.clone());
        if retry_until_done(alert, shutdown, WRITE, write).await {
            Ok(self)
        } else {
            Err(Unresolved(self.key))
        }
    }
}

/// A failed read of a segment row.
#[derive(Debug, Error)]
pub(crate) enum OpenError<E> {
    /// The segment sends transactionally, but its row does not exist.
    #[error("the segment row is missing")]
    Missing,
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
    /// A missing row is lost evidence, so it is permanent, like corrupt bytes.
    fn classify_error(&self) -> ErrorCategory {
        match self {
            Self::Missing => ErrorCategory::Permanent,
            Self::Decode(error) => error.classify_error(),
            Self::Store(error) => error.classify_error(),
        }
    }
}
