//! Retry moves use the same scheduler ticket as a clear. A successful
//! move retires the old row, so its commit only releases the delivery.

use super::{TimerManager, TimerManagerError};
use crate::Key;
use crate::state::TimerEventRef;
use crate::timers::active::Insert;
use crate::timers::retry::{Authority, Completion, RetrySlot, RetryWrite};
use crate::timers::store::TriggerStore;
use crate::timers::{CompactDateTime, TimerType, Trigger, TriggerId};
use tracing::Span;

const RETRY: TimerType = TimerType::DeferredTimer;

impl<T: TriggerStore> TimerManager<T> {
    /// Inspect the whole slot. A partial move can change the time as well as the tag.
    pub(crate) async fn retry_slot(
        &self,
        key: &Key,
    ) -> Result<Option<RetrySlot>, TimerManagerError<T::Error>> {
        self.store()
            .retry_slot(key)
            .await
            .map_err(TimerManagerError::Store)
    }

    /// Only the current owner can reuse the snapshot that authorized dispatch.
    pub(crate) async fn replace_retry(
        &self,
        key: &Key,
        old: Option<&RetrySlot>,
        time: CompactDateTime,
        completion: Option<Completion>,
    ) -> Result<RetrySlot, TimerManagerError<T::Error>> {
        let trigger = Trigger::new(key.clone(), time, RETRY, Span::current());
        self.install_retry(trigger, old, completion).await
    }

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
                .store()
                .retry_expiry(time)
                .map_err(TimerManagerError::Store)?,
        };
        self.move_retry(
            &slot,
            RetryWrite::Replace(old.map(|slot| slot.trigger.time)),
        )
        .await?;
        self.0.scheduled(&slot.trigger);
        Ok(slot)
    }

    /// A state commit on drain needs proof in the original slot.
    pub(crate) async fn keep_retry(
        &self,
        slot: &RetrySlot,
        completion: Completion,
    ) -> Result<(), TimerManagerError<T::Error>> {
        if !slot.matches(completion.retry)
            || !matches!(completion.authority, Authority::State(_))
            || completion.successor.is_some()
            || slot.expires <= CompactDateTime::now()?
        {
            return Err(TimerManagerError::InvalidRetry);
        }
        let slot = RetrySlot {
            trigger: slot.trigger.clone(),
            completion: Some(completion),
            expires: slot.expires,
        };
        self.store()
            .write_retry(&slot, RetryWrite::Keep)
            .await
            .map_err(TimerManagerError::Store)
    }

    /// Repair a stale wakeup without changing the authoritative slot.
    pub(crate) async fn repair_retry(
        &self,
        stale: &Trigger,
        slot: &RetrySlot,
    ) -> Result<(), TimerManagerError<T::Error>> {
        if stale.timer_type != RETRY || stale.key != slot.trigger.key {
            return Err(TimerManagerError::InvalidRetry);
        }
        self.move_retry(slot, RetryWrite::Repair(stale.time)).await
    }

    async fn move_retry(
        &self,
        slot: &RetrySlot,
        write: RetryWrite,
    ) -> Result<(), TimerManagerError<T::Error>> {
        let action = write
            .previous()
            .filter(|&time| time != slot.trigger.time)
            .map_or(Insert::Repair, Insert::Replace);
        let insert = self
            .0
            .scheduler
            .insert(slot.trigger.clone(), action)
            .await?;
        insert
            .ticket
            .run(self.store().write_retry(slot, write))
            .await
            .map_err(TimerManagerError::Store)
    }

    /// Retire a confirmed drain during admission, before the retry fires.
    pub(crate) async fn retire_retry(
        &self,
        key: &Key,
        retry: TimerEventRef,
    ) -> Result<(), TimerManagerError<T::Error>> {
        let id = TriggerId::new(key, retry.time, RETRY);
        let ticket = self.0.scheduler.unschedule(id).await?.ok_or(TimerManagerError::InvalidRetry)?;
        ticket.run(self.store().remove_retry(key, retry.time)).await.map_err(TimerManagerError::Store)
    }
}
