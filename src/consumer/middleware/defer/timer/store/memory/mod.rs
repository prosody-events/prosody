//! In-memory timer defer store for testing.
//!
//! Uses [`scc::HashMap`] for lock-free concurrent access. All data is volatile.

use super::provider::TimerDeferStoreProvider;
use super::{Head, Retry, Successor, TimerConflict, TimerDeferStore, TimerRetryCompletionResult};
use crate::otel::SpanRelation;
use crate::related_span;
use crate::timers::datetime::CompactDateTime;
use crate::timers::{TimerType, Trigger};
use crate::{Key, Partition, Topic};
use ahash::RandomState;
use opentelemetry::Context;
use scc::HashMap;
use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;
use uuid::Uuid;

/// Timer entry with span context for reconstruction.
#[derive(Clone, Debug)]
struct StoredTimer {
    key: Key,
    time: CompactDateTime,
    /// The tag of the timer when it was deferred. See the `tag` field of
    /// [`CachedTimerEntry`](super::CachedTimerEntry).
    tag: i32,
    context: Context,
    successor: Successor,
}

impl StoredTimer {
    fn from_trigger(trigger: &Trigger) -> Self {
        Self {
            key: trigger.key.clone(),
            time: trigger.time,
            tag: trigger.tag,
            context: trigger.context(),
            successor: Successor::Empty,
        }
    }

    /// Reconstructs the retry trigger with its stored tag, carrying the live
    /// reload span.
    ///
    /// Reload time is dispatch time for a deferred retry: this path never
    /// passes through `set_dispatch_span`, so the `timer_defer.load` span
    /// built here from the stored scheduling context per `linking` IS the
    /// dispatch span, and the trigger carries it live for the handler.
    fn to_trigger(&self, linking: SpanRelation) -> Trigger {
        let span = related_span!(linking, self.context.clone(), "timer_defer.load", key = %self.key, timer.fire_time = %self.time.to_rfc3339(), timer.type = ?TimerType::Application, cached = false);
        let trigger = Trigger::with_tag(
            self.key.clone(),
            self.time,
            TimerType::Application,
            self.tag,
            span.clone(),
        );
        trigger.set_span(span);
        trigger
    }
}

/// A queue keeps the time of its only tentative change until the owner
/// completes or restores that row.
#[derive(Debug, Default)]
struct Queue {
    timers: BTreeMap<CompactDateTime, StoredTimer>,
    retry_count: u32,
    pending: Option<CompactDateTime>,
}

/// One store per segment. The last removal drops the queue for that key.
#[derive(Clone, Debug)]
pub struct MemoryTimerDeferStore {
    assignment: Uuid,
    queues: Arc<HashMap<Key, Queue, RandomState>>,
    timer_spans: SpanRelation,
}

impl MemoryTimerDeferStore {
    async fn insert(&self, trigger: &Trigger, retry: Retry) -> Result<(), TimerConflict> {
        let mut entry = self
            .queues
            .entry_async(trigger.key.clone())
            .await
            .or_default();
        let queue = entry.get_mut();
        if queue.pending == Some(trigger.time) {
            return Err(TimerConflict::Pending);
        }
        if queue
            .timers
            .get(&trigger.time)
            .is_some_and(|row| matches!(row.successor, Successor::Waiting(..)))
        {
            return Ok(());
        }
        queue
            .timers
            .insert(trigger.time, StoredTimer::from_trigger(trigger));
        if retry == Retry::Reset {
            queue.retry_count = 0;
        }
        Ok(())
    }

    /// Creates an empty store with the given span relation.
    #[must_use]
    pub fn new(timer_spans: SpanRelation) -> Self {
        Self {
            assignment: Uuid::new_v4(),
            queues: Arc::new(HashMap::with_hasher(RandomState::new())),
            timer_spans,
        }
    }
}

impl Default for MemoryTimerDeferStore {
    fn default() -> Self {
        Self::new(SpanRelation::default())
    }
}

impl TimerDeferStore for MemoryTimerDeferStore {
    type Error = TimerConflict;

    fn assignment(&self) -> Uuid {
        self.assignment
    }

    async fn defer_first_timer(&self, trigger: &Trigger) -> Result<(), Self::Error> {
        self.insert(trigger, Retry::Reset).await
    }

    async fn set_successor(
        &self,
        key: &Key,
        time: CompactDateTime,
        tag: i32,
        next: &Successor,
    ) -> Result<(), Self::Error> {
        let mut entry = self
            .queues
            .get_async(key.as_ref())
            .await
            .ok_or(TimerConflict::Stale)?;
        let queue = entry.get_mut();
        let row = queue
            .timers
            .get_mut(&time)
            .filter(|row| row.tag == tag)
            .ok_or(TimerConflict::Stale)?;
        queue.pending = next.pending_after(time, tag, queue.pending)?;
        row.successor.clone_from(next);
        Ok(())
    }

    async fn complete_retry_success(
        &self,
        key: &Key,
        time: CompactDateTime,
        tag: i32,
    ) -> Result<TimerRetryCompletionResult, Self::Error> {
        let Some(mut entry) = self.queues.get_async(key.as_ref()).await else {
            return Ok(TimerRetryCompletionResult::Completed);
        };
        let queue = entry.get_mut();
        if let Some(row) = queue.timers.get_mut(&time).filter(|row| row.tag == tag) {
            queue.retry_count = 0;
            queue.pending = queue.pending.filter(|&current| current != time);
            if let Some(next) = row.successor.replacement() {
                row.tag = next.tag;
                row.context.clone_from(&next.context);
                row.successor = Successor::Empty;
            } else {
                queue.timers.remove(&time);
            }
        }
        if queue.timers.is_empty() {
            let _ = entry.remove();
            return Ok(TimerRetryCompletionResult::Completed);
        }
        Ok(TimerRetryCompletionResult::MoreTimers)
    }

    async fn read_head(&self, key: &Key) -> Result<Option<Head>, Self::Error> {
        let linking = self.timer_spans;
        let result = self.queues.get_async(key.as_ref()).await.and_then(|entry| {
            let queue = entry.get();
            queue.timers.first_key_value().map(|(_, stored)| {
                (
                    stored.to_trigger(linking),
                    queue.retry_count,
                    stored.successor.clone(),
                    queue.pending.is_some(),
                )
            })
        });

        Ok(result)
    }

    async fn pending(&self, key: &Key) -> Result<Option<(Trigger, Successor)>, Self::Error> {
        Ok(self.queues.get_async(key.as_ref()).await.and_then(|entry| {
            let queue = entry.get();
            queue
                .timers
                .get(&queue.pending?)
                .map(|row| (row.to_trigger(self.timer_spans), row.successor.clone()))
        }))
    }

    async fn has_pending(&self, key: &Key) -> Result<bool, Self::Error> {
        Ok(self
            .queues
            .get_async(key.as_ref())
            .await
            .is_some_and(|entry| {
                entry
                    .get()
                    .timers
                    .values()
                    .any(|row| !matches!(row.successor, Successor::Empty))
            }))
    }

    fn scan(
        &self,
        key: &Key,
    ) -> impl Future<Output = Result<(Vec<CompactDateTime>, bool), Self::Error>> + Send + 'static
    {
        let queues = Arc::clone(&self.queues);
        let key = key.clone();

        async move {
            Ok(queues
                .get_async(key.as_ref())
                .await
                .map_or_default(|entry| {
                    let queue = entry.get();
                    (
                        queue.timers.keys().copied().collect(),
                        queue.pending.is_some(),
                    )
                }))
        }
    }

    async fn append_deferred_timer(&self, trigger: &Trigger) -> Result<(), Self::Error> {
        self.insert(trigger, Retry::Keep).await
    }

    async fn remove_deferred_timer(
        &self,
        key: &Key,
        time: CompactDateTime,
    ) -> Result<(), Self::Error> {
        if let Some(mut entry) = self.queues.get_async(key.as_ref()).await {
            let queue = entry.get_mut();
            if queue.pending == Some(time) {
                return Err(TimerConflict::Pending);
            }
            queue.timers.remove(&time);
            if queue.timers.is_empty() {
                let _ = entry.remove();
            }
        }
        Ok(())
    }

    async fn set_retry_count(&self, key: &Key, retry_count: u32) -> Result<(), Self::Error> {
        if let Some(mut entry) = self.queues.get_async(key.as_ref()).await {
            entry.get_mut().retry_count = retry_count;
        }
        Ok(())
    }

    async fn delete_key(&self, key: &Key) -> Result<(), Self::Error> {
        if let Some(entry) = self.queues.get_async(key.as_ref()).await {
            if entry.get().pending.is_some() {
                return Err(TimerConflict::Pending);
            }
            let _ = entry.remove();
        }
        Ok(())
    }
}

/// Creates isolated in-memory stores per partition.
#[derive(Clone, Copy, Debug, Default)]
pub struct MemoryTimerDeferStoreProvider {
    timer_spans: SpanRelation,
}

impl MemoryTimerDeferStoreProvider {
    /// Creates a new provider.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates a provider with a specific span linking strategy.
    #[must_use]
    pub fn with_linking(timer_spans: SpanRelation) -> Self {
        Self { timer_spans }
    }
}

impl TimerDeferStoreProvider for MemoryTimerDeferStoreProvider {
    type Store = MemoryTimerDeferStore;

    fn create_store(
        &self,
        _topic: Topic,
        _partition: Partition,
        _consumer_group: &str,
    ) -> Self::Store {
        MemoryTimerDeferStore::new(self.timer_spans)
    }
}

#[cfg(test)]
mod tests;
