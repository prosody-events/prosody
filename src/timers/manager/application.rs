//! The defer queue and manager can both hold a delivery until transfer ends.

use super::{
    CompactDateTime, Key, TimerManager, TimerManagerError, TimerType, Trigger, TriggerId,
    TriggerStore,
};
use crate::timers::active::SlabRow;

impl<T: TriggerStore> TimerManager<T> {
    /// Only an unloaded slab or an interrupted change needs a store lookup.
    pub(crate) async fn pending_application_timer(
        &self,
        key: &Key,
        time: CompactDateTime,
    ) -> Result<Option<Trigger>, TimerManagerError<T::Error>> {
        let id = TriggerId::new(key, time, TimerType::Application);
        match self.0.scheduler.slab_row(id).await? {
            SlabRow::Absent => Ok(None),
            SlabRow::Waiting(trigger) => Ok(Some(trigger)),
            SlabRow::Unknown => self
                .0
                .store
                .current_trigger(key, time, TimerType::Application)
                .await
                .map_err(TimerManagerError::Store),
        }
    }

    /// A partial write can leave a due timer in only one index.
    /// On `true`, schedule it through the manager to repair both indexes.
    pub(crate) async fn may_have_application_timer(
        &self,
        key: &Key,
        time: CompactDateTime,
    ) -> Result<bool, TimerManagerError<T::Error>> {
        let id = TriggerId::new(key, time, TimerType::Application);
        if !matches!(self.0.scheduler.slab_row(id).await?, SlabRow::Absent) {
            return Ok(true);
        }
        Ok(self
            .current_timer_tag(key, time, TimerType::Application)
            .await?
            .is_some())
    }

    /// Reads the durable tag for legacy residue and source retirement.
    pub(crate) async fn current_timer_tag(
        &self,
        key: &Key,
        time: CompactDateTime,
        timer_type: TimerType,
    ) -> Result<Option<i32>, TimerManagerError<T::Error>> {
        self.0
            .store
            .current_trigger(key, time, timer_type)
            .await
            .map(|trigger| trigger.map(|trigger| trigger.tag))
            .map_err(TimerManagerError::Store)
    }
}
