//! Message defer storage backend.
//!
//! Manages per-key FIFO queues of deferred message offsets with shared retry
//! counters. The [`MessageDeferStore`] trait abstracts over in-memory and
//! Cassandra implementations.
//!
//! # Key Concepts
//!
//! - **Offset queue**: Each key maintains a FIFO queue of Kafka offsets
//! - **Retry count**: Shared counter per key, reset on successful processing
//! - **Segment isolation**: Stores are scoped to
//!   `{topic}/{partition}:{consumer_group}`

pub mod cassandra;
pub mod memory;
pub mod provider;

#[cfg(test)]
pub mod tests;

use crate::error::ClassifyError;
use crate::{Key, Offset};
use smallvec::SmallVec;
use std::error::Error;
use std::future::Future;

pub use cassandra::{CassandraMessageDeferStore, CassandraMessageDeferStoreProvider};
pub use memory::{MemoryMessageDeferStore, MemoryMessageDeferStoreProvider};
pub use provider::MessageDeferStoreProvider;

/// Outcome of completing a successful retry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MessageRetryCompletionResult {
    /// The queue still has messages. Read the current head with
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
/// - [`complete_retry_success`](Self::complete_retry_success) advances queue or
///   deletes key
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

    /// Removes offset after successful processing; resets retry count or
    /// deletes key.
    fn complete_retry_success(
        &self,
        key: &Key,
        offset: Offset,
    ) -> impl Future<Output = Result<MessageRetryCompletionResult, Self::Error>> + Send {
        async move {
            self.remove_deferred_message(key, offset).await?;

            if self.get_next_deferred_message(key).await?.is_some() {
                self.set_retry_count(key, 0).await?;
                Ok(MessageRetryCompletionResult::MoreMessages)
            } else {
                self.delete_key(key).await?;
                Ok(MessageRetryCompletionResult::Completed)
            }
        }
    }

    /// Returns up to `limit` consecutive queue entries after the head, in
    /// offset order. Stores without this optimization retry only the head.
    fn offsets_after(
        &self,
        _key: &Key,
        _head: Offset,
        _limit: usize,
    ) -> impl Future<Output = Result<SmallVec<[Offset; 16]>, Self::Error>> + Send {
        async { Ok(SmallVec::new()) }
    }

    /// Removes a committed prefix. The caller holds the key from the read
    /// of the head through this write. No uncommitted offset may intervene.
    /// Set the next count to one only if `retry` names the new head.
    fn complete_through(
        &self,
        key: &Key,
        last: Offset,
        retry: Option<Offset>,
    ) -> impl Future<Output = Result<MessageRetryCompletionResult, Self::Error>> + Send {
        async move {
            while let Some((offset, _)) = self.get_next_deferred_message(key).await? {
                if offset > last {
                    return Ok(MessageRetryCompletionResult::MoreMessages);
                }
                if offset == last {
                    let result = self.complete_retry_success(key, offset).await?;
                    if let Some(retry) = retry
                        && self
                            .get_next_deferred_message(key)
                            .await?
                            .is_some_and(|(next, _)| next == retry)
                    {
                        self.set_retry_count(key, 1).await?;
                    }
                    return Ok(result);
                }
                self.remove_deferred_message(key, offset).await?;
            }
            Ok(MessageRetryCompletionResult::Completed)
        }
    }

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

    /// Low-level: removes offset without cleanup.
    fn remove_deferred_message(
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
