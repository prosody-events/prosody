//! The shared state of a [`TimerManager`](super::TimerManager) and the
//! helpers that its operations share.

use crate::Key;
use crate::state::TimerEventRef;
use crate::telemetry::partition::TelemetryPartitionSender;
use crate::timers::active::Insert;
use crate::timers::datetime::CompactDateTime;
use crate::timers::error::TimerManagerError;
use crate::timers::retry::{Completion, RetrySlot, RetryWrite};
use crate::timers::scheduler::{Inserted, TriggerScheduler};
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
    pub(super) version: SegmentVersion,
}

impl<T: TriggerStore> TimerManagerInner<T> {
    /// Cancel a waiting attempt. Return true only if the operation deleted the
    /// row. A delivery in progress keeps its original row.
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
        if let Some(original) = ticket.original() {
            ticket
                .run(self.store.add_trigger(original))
                .await
                .map_err(TimerManagerError::Store)?;
            return Ok(false);
        }
        ticket
            .run(self.store.remove_trigger(key, time, timer_type))
            .await
            .map_err(TimerManagerError::Store)?;
        Ok(true)
    }

    pub(super) async fn retire_committed(
        &self,
        key: &Key,
        timer: TimerEventRef,
    ) -> Result<(), TimerManagerError<T::Error>> {
        let current = self
            .store
            .current_trigger(key, timer.time, timer.timer_type)
            .await
            .map_err(TimerManagerError::Store)?;
        if let Some(replacement) = current.filter(|trigger| trigger.tag != timer.tag) {
            let Inserted {
                trigger, ticket, ..
            } = self.scheduler.insert(replacement, Insert::Repair).await?;
            ticket
                .run(self.store.insert_slab_trigger(trigger))
                .await
                .map_err(TimerManagerError::Store)?;
            return Ok(());
        }
        self.remove(key, timer.time, timer.timer_type)
            .await
            .map(drop)
    }

    /// Move the retry and record the instruction for the preceding delivery.
    pub(super) async fn install_retry(
        &self,
        mut trigger: Trigger,
        old: Option<&RetrySlot>,
        completion: Option<Completion>,
    ) -> Result<RetrySlot, TimerManagerError<T::Error>> {
        if old.is_some_and(|slot| slot.trigger.key != trigger.key)
            || completion
                .as_ref()
                .is_some_and(|work| old.is_none_or(|slot| !slot.matches(work.retry)))
        {
            return Err(TimerManagerError::InvalidRetry);
        }

        let time = trigger.time;
        if old.is_some_and(|slot| slot.trigger.tag == trigger.tag) {
            trigger.tag = trigger.tag.wrapping_add(1);
        }
        let slot = RetrySlot {
            trigger,
            completion,
            expires: self
                .store
                .retry_expiry(time)
                .map_err(TimerManagerError::Store)?,
        };
        self.move_retry(
            &slot,
            RetryWrite::Replace(old.map(|slot| slot.trigger.time)),
        )
        .await?;
        self.scheduled(&slot.trigger);
        Ok(slot)
    }

    /// A successful move retires the old row. Its commit only releases the
    /// delivery.
    pub(super) async fn move_retry(
        &self,
        slot: &RetrySlot,
        write: RetryWrite,
    ) -> Result<(), TimerManagerError<T::Error>> {
        let action = write
            .previous()
            .filter(|&time| time != slot.trigger.time)
            .map_or(Insert::Repair, Insert::Replace);
        let insert = self.scheduler.insert(slot.trigger.clone(), action).await?;
        insert
            .ticket
            .run(self.store.write_retry(slot, write))
            .await
            .map_err(TimerManagerError::Store)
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
