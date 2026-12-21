//! The shared state of a [`TimerManager`](super::TimerManager) and the
//! helpers that its operations share.

use crate::Key;
use crate::telemetry::partition::TelemetryPartitionSender;
use crate::timers::datetime::CompactDateTime;
use crate::timers::error::TimerManagerError;
use crate::timers::scheduler::TriggerScheduler;
#[cfg(test)]
use crate::timers::store::SegmentVersion;
use crate::timers::store::TriggerStore;
use crate::timers::{TimerType, Trigger, TriggerId};
use std::sync::Arc;

/// Internal shared state for the [`TimerManager`](super::TimerManager).
///
/// The bound `T: TriggerStore` is required because `scheduler` is typed on
/// the store's error variant.
pub struct TimerManagerInner<T: TriggerStore> {
    /// Persistent trigger store. The manager writes trigger rows, and the
    /// scheduler actor writes slab metadata with its own clone.
    pub(super) store: T,
    /// In-memory scheduler actor handle. Owns slab metadata writes, slab
    /// loading, slab cleanup, and the trigger queue.
    pub(super) scheduler: TriggerScheduler<T::Error>,
    /// Partition-scoped telemetry sender for timer lifecycle events.
    pub(super) telemetry: TelemetryPartitionSender,
    /// Consumer group ID used as the `source` field in telemetry events.
    pub(super) source: Arc<str>,
    /// The segment version that the acquisition of the partition read.
    // Partition recovery reads it. Until partition startup recovers, only
    // its tests compile it.
    #[cfg(test)]
    pub(super) version: SegmentVersion,
}

impl<T: TriggerStore> TimerManagerInner<T> {
    /// Deletes the row of a timer and removes it from memory. Returns whether
    /// it deleted the row: a delivery in progress keeps its row.
    pub(super) async fn remove(
        &self,
        key: &Key,
        time: CompactDateTime,
        timer_type: TimerType,
    ) -> Result<bool, TimerManagerError<T::Error>> {
        let id = TriggerId::new(key, time, timer_type);
        let Some(ticket) = self.scheduler.unschedule(id).await? else {
            return Ok(false);
        };
        ticket
            .run(self.store.remove_trigger(key, time, timer_type))
            .await
            .map_err(TimerManagerError::Store)?;
        Ok(true)
    }

    /// Reports a scheduled timer to telemetry.
    pub(super) fn scheduled(&self, trigger: &Trigger) {
        self.telemetry.timer_scheduled(
            trigger.key.clone(),
            trigger.time,
            trigger.timer_type,
            self.source.clone(),
        );
    }

    /// Reports a cancelled timer to telemetry.
    pub(super) fn cancelled(&self, key: &Key, time: CompactDateTime, timer_type: TimerType) {
        self.telemetry
            .timer_cancelled(key.clone(), time, timer_type, self.source.clone());
    }
}
