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
use std::time::Instant;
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

/// The delivery that a retry selected. The owner protects this row until
/// settlement, even if an earlier timer takes its place at the head.
#[derive(Clone, Debug)]
pub struct Selected {
    /// The application timer to dispatch.
    pub trigger: Trigger,
    /// Number of failed attempts.
    pub retry_count: u32,
    /// The next delivery at this time, if one waits.
    pub next: Option<Next>,
    context: Context,
    assignment: Uuid,
    snapshot: Option<Snapshot>,
}

/// A durable read can certify a displaced head until the cache changes
/// or the original row expires.
#[derive(Clone, Copy, Debug)]
struct Snapshot {
    revision: u64,
    expiry: Option<Instant>,
}

impl Selected {
    /// Select an application timer for this assignment. Volatile stores can
    /// omit the expiry. Durable stores must supply the row's deadline.
    ///
    /// # Errors
    ///
    /// Reject a retry timer or a successor with the current tag.
    pub fn new(
        assignment: Uuid,
        trigger: Trigger,
        retry_count: u32,
        next: Option<Next>,
        expiry: Option<Instant>,
    ) -> Result<Self, TimerConflict> {
        if !trigger.timer_type.is_application() {
            return Err(TimerConflict::Invalid);
        }
        validate(trigger.tag, next.as_ref())?;
        Ok(Self {
            context: trigger.context(),
            trigger,
            retry_count,
            next,
            assignment,
            snapshot: expiry.map(|end| Snapshot {
                revision: 0,
                expiry: Some(end),
            }),
        })
    }

    /// Remaining retention of the selected row. Volatile stores need no proof.
    #[must_use]
    pub fn remaining(&self) -> CompactDuration {
        let Some(snapshot) = self.snapshot else {
            return CompactDuration::MIN;
        };
        snapshot.expiry.map_or(CompactDuration::MAX, |end| {
            let left = end.saturating_duration_since(Instant::now());
            let seconds = left.as_secs() + u64::from(left.subsec_nanos() != 0);
            CompactDuration::new(u32::try_from(seconds).unwrap_or(u32::MAX))
        })
    }

    /// Leave a whole second for Cassandra to round the TTL down.
    pub(crate) fn covers(&self, window: CompactDuration) -> bool {
        self.snapshot
            .and_then(|snapshot| snapshot.expiry)
            .is_none_or(|end| {
                end.saturating_duration_since(Instant::now()).as_secs()
                    > u64::from(window.seconds())
            })
    }

    /// The original row and the confirmed retry must cover each new Kafka
    /// window, including its clock margin. Reserve one second for TTL rounding.
    pub(crate) fn rejoin_until(
        &self,
        retry: CompactDateTime,
        window: CompactDuration,
    ) -> Option<CompactDateTime> {
        let mut expiry = retry.epoch_seconds();
        if let Some(end) = self.snapshot.and_then(|snapshot| snapshot.expiry) {
            let Ok(now) = CompactDateTime::now() else {
                return None;
            };
            let left = end.saturating_duration_since(Instant::now()).as_secs();
            let seconds = u32::try_from(left).unwrap_or(u32::MAX).checked_sub(1)?;
            expiry = expiry.min(now.epoch_seconds().saturating_add(seconds));
        }
        Some(expiry.checked_sub(window.seconds())?.into())
    }

    /// Check ownership before a write.
    ///
    /// # Errors
    ///
    /// Reject an expired row or a different assignment.
    pub fn check(&self, assignment: Uuid) -> Result<(), TimerConflict> {
        if self.assignment != assignment || !self.covers(CompactDuration::MIN) {
            return Err(TimerConflict::Stale);
        }
        Ok(())
    }
}

/// The committed stage and the retention of its retry instruction.
pub type Stamp = (Uuid, CompactDuration);

/// An owner can spend this result once. A restart must use
/// [`TimerDeferStore::recover`] to check the durable state again.
#[derive(Debug)]
pub struct Prepared {
    pub(crate) rejoin_until: Option<CompactDateTime>,
    key: Key,
    drains: bool,
    change: Option<Change>,
}

/// A queue mutation for the assignment that prepared it.
#[derive(Debug)]
pub struct Change {
    assignment: Uuid,
    /// Original time of the selected delivery.
    pub time: CompactDateTime,
    /// Only a row with this tag can change.
    pub tag: i32,
    /// Install this successor or remove the row.
    pub next: Option<Next>,
    /// Store this stage with the mutation for idempotent replay.
    pub stage: Option<Stamp>,
    /// The successor must expire before this retry.
    pub wakeup: Option<CompactDateTime>,
    read: Option<cassandra::Read>,
}

impl Prepared {
    /// The row no longer matches or the store already applied the stage.
    #[must_use]
    pub fn unchanged(key: Key, empty: bool) -> Self {
        Self {
            rejoin_until: None,
            key,
            drains: empty,
            change: None,
        }
    }

    /// Prepare the matching row for settlement under the key lock.
    ///
    /// # Errors
    ///
    /// A successor must have a distinct tag and keep the queue open.
    pub fn for_delivery(
        key: Key,
        assignment: Uuid,
        time: CompactDateTime,
        tag: i32,
        next: Option<Next>,
        stage: Option<Stamp>,
        drains: bool,
    ) -> Result<Self, TimerConflict> {
        validate(tag, next.as_ref())?;
        if drains && next.is_some() {
            return Err(TimerConflict::Invalid);
        }
        Ok(Self {
            rejoin_until: None,
            key,
            drains,
            change: Some(Change {
                assignment,
                time,
                tag,
                next,
                stage,
                wakeup: None,
                read: None,
            }),
        })
    }

    /// Take the mutation once. An unchanged queue needs no write.
    ///
    /// # Errors
    ///
    /// Reject a mutation from a different assignment.
    pub fn into_change(self, assignment: Uuid) -> Result<Option<Change>, TimerConflict> {
        if self
            .change
            .as_ref()
            .is_some_and(|change| change.assignment != assignment)
        {
            return Err(TimerConflict::Stale);
        }
        Ok(self.change)
    }

    /// A delayed publication cannot give the new delivery more time than its
    /// wakeup.
    pub(crate) fn covered_by(mut self, expires: CompactDateTime) -> Self {
        if let Some(change) = &mut self.change {
            change.wakeup = Some(expires);
            // The store sets the final deadline after queue preparation.
            if let Some((_, ttl)) = &mut change.stage
                && let Ok(remaining) = expires.compact_duration_from_now()
            {
                *ttl = (*ttl).max(remaining);
            }
        }
        self
    }

    /// Key of the selected delivery.
    #[must_use]
    pub fn key(&self) -> &Key {
        &self.key
    }

    /// Whether the queue will be empty after completion.
    #[must_use]
    pub fn drains(&self) -> bool {
        self.drains
    }

    /// Whether the original delivery still needs completion.
    #[must_use]
    pub fn matches(&self) -> bool {
        self.change.is_some()
    }
}

fn validate(tag: i32, next: Option<&Next>) -> Result<(), TimerConflict> {
    if next.is_some_and(|next| next.tag == tag) {
        return Err(TimerConflict::Invalid);
    }
    Ok(())
}

/// The source of a delivery that arrives at the queue.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Insert {
    First,
    Transfer,
    Schedule,
}

impl Insert {
    /// Either the manager or the queue can hold the newer delivery after
    /// an interrupted transfer. Keep the queue order even if this repeats
    /// a delivery. A repeated schedule keeps the existing tag and trace.
    fn transfer(self, tag: i32, next: &mut Option<Next>, trigger: &Trigger) -> bool {
        if self != Self::Transfer || tag == trigger.tag || next.is_some() {
            return false;
        }
        *next = Some(Next {
            tag: trigger.tag,
            context: trigger.context(),
        });
        true
    }

    fn retry(self) -> Retry {
        match self {
            Self::First => Retry::Reset,
            Self::Transfer | Self::Schedule => Retry::Keep,
        }
    }
}

/// How the mutation affects the shared retry count.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Retry {
    Keep,
    Reset,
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

    /// Defers a timer on a fresh key (initializes retry count to 0).
    ///
    /// # Precondition
    ///
    /// Key must not already have deferred timers.
    fn defer_first_timer(
        &self,
        trigger: &Trigger,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// Transfer a fired timer from the manager to a deferred key.
    /// Preserve the queue and retry count. At an occupied time, save a
    /// distinct tag as the successor unless a successor already waits.
    fn defer_additional_timer(
        &self,
        trigger: &Trigger,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// Persist an explicit request. Keep the selected row eligible.
    fn set_successor(
        &self,
        selected: &Selected,
        next: Option<&Next>,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// Remove every row except the selected delivery and its successor.
    fn clear_except(
        &self,
        selected: &Selected,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// Determine retry coverage. Hold the key until [`Self::finish`].
    fn prepare(
        &self,
        selected: &Selected,
        next: Option<Next>,
        stage: Option<Stamp>,
    ) -> impl Future<Output = Result<Prepared, Self::Error>> + Send;

    /// Match an instruction against the durable queue before replay.
    fn recover(
        &self,
        key: &Key,
        time: CompactDateTime,
        tag: i32,
        next: Option<Next>,
        stage: Option<Stamp>,
    ) -> impl Future<Output = Result<Prepared, Self::Error>> + Send;

    /// Install the successor or remove the delivery. Reset the retry count
    /// and record the stage in the same mutation.
    fn finish(&self, prepared: Prepared) -> impl Future<Output = Result<(), Self::Error>> + Send;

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

    /// Read the earliest delivery and its successor.
    fn get_next_deferred_timer(
        &self,
        key: &Key,
    ) -> impl Future<Output = Result<Option<Selected>, Self::Error>> + Send;

    /// Read the earliest time and retry count together.
    fn head(
        &self,
        key: &Key,
    ) -> impl Future<Output = Result<Option<(CompactDateTime, u32)>, Self::Error>> + Send {
        async move {
            Ok(self
                .get_next_deferred_timer(key)
                .await?
                .map(|row| (row.trigger.time, row.retry_count)))
        }
    }

    /// Read the retry count of a live queue.
    fn is_deferred(
        &self,
        key: &Key,
    ) -> impl Future<Output = Result<Option<u32>, Self::Error>> + Send {
        async move { Ok(self.head(key).await?.map(|(_, count)| count)) }
    }

    /// Check whether the queue already holds a delivery at this time.
    fn has_time(
        &self,
        key: &Key,
        time: CompactDateTime,
    ) -> impl Future<Output = Result<bool, Self::Error>> + Send;

    /// Read all original times in application order.
    fn deferred_times(
        &self,
        key: &Key,
    ) -> impl Future<Output = Result<Vec<CompactDateTime>, Self::Error>> + Send + 'static;

    /// Append without a retry reset. A repeated schedule keeps all tags
    /// and traces at that time.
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

/// A deferred timer change that the owner cannot safely apply.
#[derive(Debug, thiserror::Error)]
pub enum TimerConflict {
    /// The original delivery no longer owns the row.
    #[error("The selected timer expired or changed owners")]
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
