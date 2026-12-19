//! Message defer storage backend.
//!
//! Manages per-key FIFO queues of deferred message offsets with shared retry
//! counters. The [`MessageDeferStore`] trait abstracts over in-memory and
//! Cassandra implementations.
//!
//! # Key Concepts
//!
//! - **Offset queue**: Each key maintains a FIFO queue of Kafka offsets
//! - **Retry count**: Shared counter per key for the queue head.
//!   [`complete_through`](MessageDeferStore::complete_through) sets it for the
//!   new head
//! - **Segment isolation**: Stores are scoped to
//!   `{topic}/{partition}:{consumer_group}`

pub mod cassandra;
pub mod memory;
pub mod provider;

#[cfg(test)]
pub mod tests;

use crate::error::ClassifyError;
use crate::{Key, Offset};
use std::error::Error;
use std::future::Future;
use std::num::NonZeroUsize;

pub use cassandra::{CassandraMessageDeferStore, CassandraMessageDeferStoreProvider};
pub use memory::{MemoryMessageDeferStore, MemoryMessageDeferStoreProvider};
pub use provider::MessageDeferStoreProvider;

/// Outcome of [`complete_through`](MessageDeferStore::complete_through).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MessageRetryCompletionResult {
    /// The queue keeps more messages. Read the new head with
    /// [`get_next_deferred_message`](MessageDeferStore::get_next_deferred_message).
    MoreMessages,

    /// The queue is empty and the store deleted the key.
    Completed,
}

/// Storage backend for deferred message offsets.
///
/// Each key maintains a FIFO queue of Kafka offsets with a shared retry
/// counter. Segment context (`topic/partition/consumer_group`) is established
/// at store construction.
///
/// # Invariants
///
/// - Use [`defer_first_message`](Self::defer_first_message) for first failure,
///   [`defer_additional_message`](Self::defer_additional_message) for
///   subsequent
/// - Messages retry in offset order; retry count applies to queue head
/// - The stored head is the minimum live offset after every write
/// - [`complete_through`](Self::complete_through) removes a prefix of the
///   queue, or deletes the key when no offset remains
pub trait MessageDeferStore: Clone + Send + Sync + 'static {
    /// Error type. Must implement [`ClassifyError`] for retry decisions.
    type Error: Error + ClassifyError + Send + Sync + 'static;

    /// Defers a message on a fresh key (initializes retry count to 0).
    ///
    /// # Precondition
    ///
    /// Key must not already have deferred messages.
    fn defer_first_message(
        &self,
        key: &Key,
        offset: Offset,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// Appends offset to an existing deferred key (preserves retry count).
    ///
    /// # Precondition
    ///
    /// Key must already have deferred messages.
    fn defer_additional_message(
        &self,
        key: &Key,
        offset: Offset,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send {
        async move { self.append_deferred_message(key, offset).await }
    }

    /// Removes each offset up to `through`, sets the retry count of the
    /// entry after them to `retry_count`, and deletes the key when no offset
    /// remains.
    fn complete_through(
        &self,
        key: &Key,
        through: Offset,
        retry_count: u32,
    ) -> impl Future<Output = Result<MessageRetryCompletionResult, Self::Error>> + Send;

    /// Increments retry count after failed attempt; returns new count.
    fn increment_retry_count(
        &self,
        key: &Key,
        current_retry_count: u32,
    ) -> impl Future<Output = Result<u32, Self::Error>> + Send {
        async move {
            let new_count = current_retry_count.saturating_add(1);
            self.set_retry_count(key, new_count).await?;
            Ok(new_count)
        }
    }

    /// Returns oldest offset and retry count, or `None` if key not deferred.
    fn get_next_deferred_message(
        &self,
        key: &Key,
    ) -> impl Future<Output = Result<Option<(Offset, u32)>, Self::Error>> + Send;

    /// Appends to `into` the live offsets above `after`, in order, at most
    /// `limit` of them. The caller owns the buffer.
    fn offsets_after(
        &self,
        key: &Key,
        after: Offset,
        limit: NonZeroUsize,
        into: &mut (impl Extend<Offset> + Send),
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// Returns retry count if deferred, `None` otherwise. Cheaper than
    /// [`get_next_deferred_message`](Self::get_next_deferred_message).
    fn is_deferred(
        &self,
        key: &Key,
    ) -> impl Future<Output = Result<Option<u32>, Self::Error>> + Send {
        async move {
            Ok(self
                .get_next_deferred_message(key)
                .await?
                .map(|(_, count)| count))
        }
    }

    /// Low-level: appends offset without touching retry count.
    fn append_deferred_message(
        &self,
        key: &Key,
        offset: Offset,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// Internal: sets retry count directly.
    fn set_retry_count(
        &self,
        key: &Key,
        retry_count: u32,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// Internal: deletes all data for a key.
    fn delete_key(&self, key: &Key) -> impl Future<Output = Result<(), Self::Error>> + Send;
}
