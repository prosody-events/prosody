//! Timer defer storage backend.
//!
//! Manages per-key FIFO queues of deferred timers with shared retry counters
//! and OpenTelemetry span context preservation.

pub mod cassandra;
pub mod memory;
pub mod provider;

#[cfg(test)]
pub mod tests;

use crate::Key;
use crate::error::{ClassifyError, ErrorCategory};
use crate::timers::Trigger;
use crate::timers::datetime::CompactDateTime;
use crate::timers::duration::CompactDuration;
use opentelemetry::Context;
use std::error::Error;
use std::future::Future;
use uuid::Uuid;

pub use cassandra::{CassandraTimerDeferStore, CassandraTimerDeferStoreProvider};
pub use memory::{MemoryTimerDeferStore, MemoryTimerDeferStoreProvider};
pub use provider::TimerDeferStoreProvider;

/// A second delivery at the same original time. Only the current tag can run.
#[derive(Clone, Debug)]
pub struct Next {
    /// The new tag must differ from the current tag.
    pub tag: i32,
    /// Trace context of the schedule.
    pub context: Context,
}

/// The dedup retention that applied when the attempt wrote its timer change.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Window {
    /// The assignment that established this recovery window.
    pub assignment: Uuid,
    /// The original write time. Retries keep this time.
    pub written: CompactDateTime,
    /// Maximum age at which a missing record can prove an abort.
    pub ttl: CompactDuration,
}

/// The next delivery of a deferred timer. An explicit commit changes the
/// request immediately. A final flush must wait for the outcome of the call.
#[derive(Clone, Debug, Default)]
pub enum Successor {
    /// No request.
    #[default]
    Empty,
    /// Keep the new request only if the call succeeds.
    Adding(Next, Window),
    /// Keep this request even if the call fails.
    Waiting(Next, Window),
    /// Drop the previous request only if the call succeeds.
    Cancelling(Next, Window),
}

impl Successor {
    /// The delivery that takes the row after success.
    #[must_use]
    pub fn replacement(&self) -> Option<&Next> {
        match self {
            Self::Adding(next, _) | Self::Waiting(next, _) => Some(next),
            Self::Empty | Self::Cancelling(..) => None,
        }
    }

    /// Whether a later operation must wait for the outcome of this change.
    #[must_use]
    pub fn pending(&self) -> bool {
        matches!(self, Self::Adding(..) | Self::Cancelling(..))
    }

    /// Only one call per key can await an outcome. Its original time
    /// identifies the row even if an earlier timer becomes the head.
    fn pending_after(
        &self,
        time: CompactDateTime,
        tag: i32,
        pending: Option<CompactDateTime>,
    ) -> Result<Option<CompactDateTime>, TimerConflict> {
        self.validate(tag)?;
        if !self.pending() {
            return Ok(pending.filter(|&current| current != time));
        }
        if pending.is_some_and(|current| current != time) {
            return Err(TimerConflict::Pending);
        }
        Ok(Some(time))
    }

    fn validate(&self, tag: i32) -> Result<(), TimerConflict> {
        match self {
            Self::Adding(next, _) | Self::Waiting(next, _) | Self::Cancelling(next, _)
                if next.tag == tag =>
            {
                Err(TimerConflict::Invalid)
            }
            _ => Ok(()),
        }
    }
}

/// The earliest delivery, its retry count, its successor and whether
/// any row of this key has a tentative change.
pub type Head = (Trigger, u32, Successor, bool);

/// How the mutation affects the shared retry count.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Retry {
    Keep,
    Reset,
}

/// Outcome of completing a successful timer retry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimerRetryCompletionResult {
    /// The queue still has a timer. Only a matching tag resets the retry count.
    MoreTimers,

    /// The queue is empty and the store deleted the key.
    Completed,
}

/// Storage backend for deferred timer entries.
///
/// Each key maintains a FIFO queue of timers (indexed by `original_time`) with
/// a shared retry counter. Segment context is established at construction.
///
/// # Key Differences from `MessageDeferStore`
///
/// - Stores `Trigger` with serialized span context (W3C trace format)
/// - Reconstructs spans on read via [`related_span!`](crate::related_span)
///
/// # Invariants
///
/// - Use [`defer_first_timer`](Self::defer_first_timer) for first failure,
///   [`defer_additional_timer`](Self::defer_additional_timer) for subsequent
/// - Timers retry in time order; retry count applies to queue head
pub trait TimerDeferStore: Clone + Send + Sync + 'static {
    /// Error type. Must implement [`ClassifyError`] for retry decisions.
    type Error: Error + ClassifyError + Send + Sync + 'static;

    /// Each new partition assignment has a unique ID. Store clones share it.
    fn assignment(&self) -> Uuid;

    /// Defers a timer on a fresh key (initializes retry count to 0).
    ///
    /// # Precondition
    ///
    /// Key must not already have deferred timers.
    fn defer_first_timer(
        &self,
        trigger: &Trigger,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// Appends timer to an existing deferred key (preserves retry count).
    ///
    /// # Precondition
    ///
    /// Key must already have deferred timers.
    fn defer_additional_timer(
        &self,
        trigger: &Trigger,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send {
        async move { self.append_deferred_timer(trigger).await }
    }

    /// Updates the request only while the current delivery owns this row.
    fn set_successor(
        &self,
        key: &Key,
        time: CompactDateTime,
        tag: i32,
        next: &Successor,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// Completes exactly one delivery. A replay with a stale tag changes
    /// nothing.
    fn complete_retry_success(
        &self,
        key: &Key,
        time: CompactDateTime,
        tag: i32,
    ) -> impl Future<Output = Result<TimerRetryCompletionResult, Self::Error>> + Send;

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

    /// Read the [`Head`] in one operation.
    fn read_head(
        &self,
        key: &Key,
    ) -> impl Future<Output = Result<Option<Head>, Self::Error>> + Send;

    /// Returns the oldest timer with its retry count and successor.
    fn get_next_deferred_timer(
        &self,
        key: &Key,
    ) -> impl Future<Output = Result<Option<(Trigger, u32, Successor)>, Self::Error>> + Send {
        async move {
            Ok(self
                .read_head(key)
                .await?
                .map(|(timer, count, successor, _)| (timer, count, successor)))
        }
    }

    /// Returns the retry count for a deferred key.
    fn is_deferred(
        &self,
        key: &Key,
    ) -> impl Future<Output = Result<Option<u32>, Self::Error>> + Send {
        async move {
            Ok(self
                .get_next_deferred_timer(key)
                .await?
                .map(|(_, count, _)| count))
        }
    }

    /// Finds the one tentative change, even if an earlier timer took the head.
    /// Resolve this change before another call writes a tentative change.
    fn pending(
        &self,
        key: &Key,
    ) -> impl Future<Output = Result<Option<(Trigger, Successor)>, Self::Error>> + Send;

    /// Checks all rows for an outstanding successor after incomplete admission.
    /// This check includes explicit commits and can scan the queue.
    fn has_pending(&self, key: &Key) -> impl Future<Output = Result<bool, Self::Error>> + Send;

    /// Read all times in ascending order. The second value tells whether
    /// any row has a tentative change.
    fn scan(
        &self,
        key: &Key,
    ) -> impl Future<Output = Result<(Vec<CompactDateTime>, bool), Self::Error>> + Send + 'static;

    /// Returns all deferred times for a key in ascending order.
    fn deferred_times(
        &self,
        key: &Key,
    ) -> impl Future<Output = Result<Vec<CompactDateTime>, Self::Error>> + Send + 'static {
        let scan = self.scan(key);
        async move { Ok(scan.await?.0) }
    }

    /// Append without a retry reset. A repeated schedule preserves both
    /// tags and the trace of a waiting successor.
    fn append_deferred_timer(
        &self,
        trigger: &Trigger,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// Low-level: removes timer without cleanup.
    fn remove_deferred_timer(
        &self,
        key: &Key,
        time: CompactDateTime,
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

/// A single waiting time limits duplicate checks to that time. If more
/// than one time can have a request, the second field is null.
type WaitingHint = (i32, Option<CompactDateTime>);

/// Cached timer state: time, trace context, and retry count.
///
/// Caches `Context` rather than `Trigger` because spans get replaced with
/// `Span::none()` after processing. Fresh spans are created at read time via
/// [`related_span!`](crate::related_span).
#[derive(Clone, Debug)]
pub struct CachedTimerEntry {
    /// Earliest timer's fire time.
    pub time: CompactDateTime,
    /// The current delivery keeps its tag until completion. Older rows
    /// without a tag use zero.
    pub tag: i32,
    /// Request at the same time as this delivery.
    pub successor: Successor,
    /// Original time of the one tentative change of this key.
    pub(super) pending: Option<CompactDateTime>,
    /// The longest TTL and the time of a single waiting successor.
    pub(super) waiting: Option<WaitingHint>,
    /// Parent trace context for span reconstruction.
    pub context: Context,
    /// Retry count for backoff calculation.
    pub retry_count: u32,
}

/// A deferred timer change that the owner cannot safely apply.
#[derive(Debug, thiserror::Error)]
pub enum TimerConflict {
    /// The previous call has no known outcome.
    #[error("A deferred timer still has a pending change")]
    Pending,
    /// The original delivery no longer owns the row.
    #[error("The deferred timer changed before its successor write")]
    Stale,
    /// The stored change cannot identify a distinct delivery.
    #[error("The deferred timer has an invalid successor")]
    Invalid,
}

impl ClassifyError for TimerConflict {
    fn classify_error(&self) -> ErrorCategory {
        ErrorCategory::Terminal
    }
}
