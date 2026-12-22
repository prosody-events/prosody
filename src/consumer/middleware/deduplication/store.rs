//! Deduplication store traits.
//!
//! Abstracts over storage backends for checking and recording processed message
//! identifiers.

use crate::error::ClassifyError;
use crate::{Partition, Topic};
use std::error::Error;
use std::future::{Future, ready};
use uuid::Uuid;

/// Storage backend for deduplication identifiers.
///
/// Each implementation stores identifiers for processed messages.
/// Store operations return errors to the caller.
pub trait DeduplicationStore: Clone + Send + Sync + 'static {
    /// Error type for store operations.
    ///
    /// Bounded [`ClassifyError`] (mirroring [`TriggerStore::Error`]) so the
    /// admission can preserve the underlying store classification
    /// rather than flattening every read failure to a single category.
    ///
    /// [`TriggerStore::Error`]: crate::timers::store::TriggerStore::Error
    type Error: ClassifyError + Error + Send + Sync + 'static;

    /// Read or replace the segment decision. Empty bytes mean idle.
    /// Every assignment requires this row, even if the topic has no
    /// transactional sends. Return `None` for an absent row or an unsupported
    /// write.
    fn pending(
        &self,
        _segment: Uuid,
        _write: Option<&[u8]>,
    ) -> impl Future<Output = Result<Option<Vec<u8>>, Self::Error>> + Send {
        ready(Ok(None))
    }

    /// Checks whether a deduplication identifier has already been recorded.
    fn exists(&self, id: Uuid) -> impl Future<Output = Result<bool, Self::Error>> + Send;

    /// Records a deduplication identifier.
    fn insert(&self, id: Uuid) -> impl Future<Output = Result<(), Self::Error>> + Send;
}

/// Factory for creating per-partition [`DeduplicationStore`] instances.
pub trait DeduplicationStoreProvider: Clone + Send + Sync + 'static {
    /// The store type created by this provider.
    type Store: DeduplicationStore;

    /// Creates a store instance. The `topic`, `partition`, and
    /// `consumer_group` parameters are available for scoping but may be
    /// unused by implementations that use a global table.
    fn create_store(&self, topic: Topic, partition: Partition, consumer_group: &str)
    -> Self::Store;
}
