//! In-memory timer defer store for testing.
//!
//! Uses [`scc::HashMap`] for lock-free concurrent access. All data is volatile.

use super::provider::TimerDeferStoreProvider;
use super::{
    Insert, Next, Prepared, Retry, Selected, Stamp, TimerConflict, TimerDeferStore, validate,
};
use crate::otel::SpanRelation;
use crate::related_span;
use crate::segment::partition_segment_id;
#[cfg(test)]
use crate::state::tests::support::Hold;
use crate::timers::datetime::CompactDateTime;
use crate::timers::{TimerType, Trigger};
use crate::{Key, Partition, SegmentId, Topic};
use ahash::RandomState;
use educe::Educe;
use opentelemetry::Context;
use scc::HashMap;
use scc::hash_map::OccupiedEntry;
use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;
use uuid::Uuid;

/// Timer entry with span context for reconstruction.
#[derive(Clone, Debug)]
struct StoredTimer {
    key: Key,
    time: CompactDateTime,
    tag: i32,
    context: Context,
    successor: Option<Next>,
}

impl StoredTimer {
    fn from_trigger(trigger: &Trigger) -> Self {
        Self {
            key: trigger.key.clone(),
            time: trigger.time,
            tag: trigger.tag,
            context: trigger.context(),
            successor: None,
        }
    }

    /// Each dispatch starts a new span from the original trace.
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

/// A replay cannot apply the same stage to a new timer with a reused tag.
#[derive(Debug, Default)]
struct Queue {
    timers: BTreeMap<CompactDateTime, StoredTimer>,
    retry_count: u32,
    applied: Option<Uuid>,
}

/// The last removal drops the queue for that key and segment.
type Queues = HashMap<(SegmentId, Key), Queue, RandomState>;

/// A view of the queues of one segment for one assignment.
#[derive(Clone, Educe)]
#[educe(Debug)]
pub struct MemoryTimerDeferStore {
    assignment: Uuid,
    segment: SegmentId,
    queues: Arc<Queues>,
    timer_spans: SpanRelation,
    #[cfg(test)]
    #[educe(Debug(ignore))]
    reply: Option<Arc<Hold>>,
}

impl MemoryTimerDeferStore {
    fn address(&self, key: &Key) -> (SegmentId, Key) {
        (self.segment, key.clone())
    }

    async fn insert(&self, trigger: &Trigger, insert: Insert) -> Result<(), TimerConflict> {
        let mut entry = self
            .queues
            .entry_async(self.address(&trigger.key))
            .await
            .or_default();
        let queue = entry.get_mut();
        if queue
            .timers
            .get(&trigger.time)
            .is_some_and(|row| insert.preserves(row.successor.as_ref()))
        {
            return Ok(());
        }
        queue
            .timers
            .insert(trigger.time, StoredTimer::from_trigger(trigger));
        if insert.retry() == Retry::Reset {
            queue.retry_count = 0;
        }
        Ok(())
    }

    /// Pause the completion reply after the mutation releases the key.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn with_reply(mut self, reply: Arc<Hold>) -> Self {
        self.reply = Some(reply);
        self
    }

    /// Creates an empty store with the given span relation.
    #[must_use]
    pub fn new(timer_spans: SpanRelation) -> Self {
        MemoryTimerDeferStoreProvider::with_linking(timer_spans).assign(SegmentId::nil())
    }
}

impl Default for MemoryTimerDeferStore {
    fn default() -> Self {
        Self::new(SpanRelation::default())
    }
}

impl TimerDeferStore for MemoryTimerDeferStore {
    type Error = TimerConflict;

    async fn defer_first_timer(&self, trigger: &Trigger) -> Result<(), Self::Error> {
        self.insert(trigger, Insert::First).await
    }

    async fn defer_additional_timer(&self, trigger: &Trigger) -> Result<(), Self::Error> {
        self.insert(trigger, Insert::Transfer).await
    }

    async fn set_successor(
        &self,
        selected: &Selected,
        next: Option<&Next>,
    ) -> Result<(), Self::Error> {
        selected.check(self.assignment)?;
        let trigger = &selected.trigger;
        validate(trigger.tag, next)?;
        let mut entry = self
            .queues
            .get_async(&self.address(&trigger.key))
            .await
            .ok_or(TimerConflict::Stale)?;
        let row = entry
            .get_mut()
            .timers
            .get_mut(&trigger.time)
            .filter(|row| row.tag == trigger.tag)
            .ok_or(TimerConflict::Stale)?;
        if row.successor.as_ref().map(|value| value.tag) != next.map(|value| value.tag) {
            row.successor = next.cloned();
        }
        Ok(())
    }

    async fn clear_except(&self, selected: &Selected) -> Result<(), Self::Error> {
        selected.check(self.assignment)?;
        let trigger = &selected.trigger;
        let mut entry = self
            .queues
            .get_async(&self.address(&trigger.key))
            .await
            .ok_or(TimerConflict::Stale)?;
        let timers = &mut entry.get_mut().timers;
        if timers
            .get(&trigger.time)
            .is_none_or(|row| row.tag != trigger.tag)
        {
            return Err(TimerConflict::Stale);
        }
        timers.retain(|time, _| *time == trigger.time);
        Ok(())
    }

    async fn prepare(
        &self,
        selected: &Selected,
        next: Option<Next>,
        stage: Option<Stamp>,
    ) -> Result<Prepared, Self::Error> {
        selected.check(self.assignment)?;
        let trigger = &selected.trigger;
        let plan = self
            .recover(&trigger.key, trigger.time, trigger.tag, next, stage)
            .await?;
        if !plan.matches() {
            return Err(TimerConflict::Stale);
        }
        Ok(plan)
    }

    async fn recover(
        &self,
        key: &Key,
        time: CompactDateTime,
        tag: i32,
        next: Option<Next>,
        stage: Option<Stamp>,
    ) -> Result<Prepared, Self::Error> {
        validate(tag, next.as_ref())?;
        let entry = self.queues.get_async(&self.address(key)).await;
        let queue = entry.as_ref().map(OccupiedEntry::get);
        let matches = queue.is_some_and(|queue| {
            stage.is_none_or(|(id, _)| Some(id) != queue.applied)
                && queue.timers.get(&time).is_some_and(|row| row.tag == tag)
        });
        let drains = queue.is_none_or(|queue| matches && next.is_none() && queue.timers.len() == 1);
        if !matches {
            return Ok(Prepared::unchanged(key.clone(), drains));
        }
        Prepared::for_delivery(key.clone(), self.assignment, time, tag, next, stage, drains)
    }

    async fn finish(&self, prepared: Prepared) -> Result<(), Self::Error> {
        let address = self.address(prepared.key());
        let Some(change) = prepared.into_change(self.assignment)? else {
            return Ok(());
        };
        {
            let Some(mut entry) = self.queues.get_async(&address).await else {
                return Ok(());
            };
            let queue = entry.get_mut();
            if change
                .stage
                .is_some_and(|(id, _)| Some(id) == queue.applied)
            {
                return Ok(());
            }
            let Some(row) = queue
                .timers
                .get_mut(&change.time)
                .filter(|row| row.tag == change.tag)
            else {
                return Ok(());
            };
            queue.retry_count = 0;
            if let Some((id, _)) = change.stage {
                queue.applied = Some(id);
            }
            if let Some(next) = change.next {
                row.tag = next.tag;
                row.context = next.context;
                row.successor = None;
            } else {
                queue.timers.remove(&change.time);
                if queue.timers.is_empty() {
                    let _ = entry.remove();
                }
            }
        }
        #[cfg(test)]
        if let Some(reply) = &self.reply {
            reply.park().await;
        }
        Ok(())
    }

    async fn get_next_deferred_timer(&self, key: &Key) -> Result<Option<Selected>, Self::Error> {
        let entry = self.queues.get_async(&self.address(key)).await;
        Ok(entry.and_then(|entry| {
            let queue = entry.get();
            let (_, row) = queue.timers.first_key_value()?;
            Some(Selected {
                trigger: row.to_trigger(self.timer_spans),
                retry_count: queue.retry_count,
                next: row.successor.clone(),
                context: row.context.clone(),
                assignment: self.assignment,
                snapshot: None,
            })
        }))
    }

    async fn has_time(&self, key: &Key, time: CompactDateTime) -> Result<bool, Self::Error> {
        Ok(self
            .queues
            .get_async(&self.address(key))
            .await
            .is_some_and(|entry| entry.get().timers.contains_key(&time)))
    }

    fn deferred_times(
        &self,
        key: &Key,
    ) -> impl Future<Output = Result<Vec<CompactDateTime>, Self::Error>> + Send + 'static {
        let queues = Arc::clone(&self.queues);
        let address = self.address(key);
        async move {
            Ok(queues
                .get_async(&address)
                .await
                .map_or_default(|entry| entry.get().timers.keys().copied().collect()))
        }
    }

    async fn append_deferred_timer(&self, trigger: &Trigger) -> Result<(), Self::Error> {
        self.insert(trigger, Insert::Schedule).await
    }

    async fn remove_deferred_timer(
        &self,
        key: &Key,
        time: CompactDateTime,
    ) -> Result<(), Self::Error> {
        if let Some(mut entry) = self.queues.get_async(&self.address(key)).await {
            let queue = entry.get_mut();
            queue.timers.remove(&time);
            if queue.timers.is_empty() {
                let _ = entry.remove();
            }
        }
        Ok(())
    }

    async fn set_retry_count(&self, key: &Key, retry_count: u32) -> Result<(), Self::Error> {
        if let Some(mut entry) = self.queues.get_async(&self.address(key)).await {
            entry.get_mut().retry_count = retry_count;
        }
        Ok(())
    }

    async fn delete_key(&self, key: &Key) -> Result<(), Self::Error> {
        if let Some(entry) = self.queues.get_async(&self.address(key)).await {
            let _ = entry.remove();
        }
        Ok(())
    }
}

/// The provider and its clones keep each segment's rows across assignments.
/// A new owner must read the row again before it can complete a delivery.
#[derive(Clone, Debug, Default)]
pub struct MemoryTimerDeferStoreProvider {
    queues: Arc<Queues>,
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
        Self {
            queues: Arc::default(),
            timer_spans,
        }
    }

    fn assign(&self, segment: SegmentId) -> MemoryTimerDeferStore {
        MemoryTimerDeferStore {
            assignment: Uuid::new_v4(),
            segment,
            queues: Arc::clone(&self.queues),
            timer_spans: self.timer_spans,
            #[cfg(test)]
            reply: None,
        }
    }
}

impl TimerDeferStoreProvider for MemoryTimerDeferStoreProvider {
    type Store = MemoryTimerDeferStore;

    fn create_store(
        &self,
        topic: Topic,
        partition: Partition,
        consumer_group: &str,
    ) -> Self::Store {
        self.assign(partition_segment_id(topic, partition, consumer_group))
    }
}

#[cfg(test)]
mod tests;
