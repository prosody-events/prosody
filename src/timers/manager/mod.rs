//! Each segment has a timer manager. Its scheduler preloads slabs and
//! delivers pending timers. Each timer type has its own permit limit.

mod inner;

use crate::consumer::partition::ShutdownPhase;
use crate::heartbeat::HeartbeatRegistry;
use crate::state::TimerEventRef;
use crate::telemetry::partition::TelemetryPartitionSender;
use crate::timers::active::{Insert, Listed, SlabRow, TimerSnapshot};
use crate::timers::datetime::CompactDateTime;
use crate::{Key, Partition, Topic};

pub use crate::timers::error::TimerManagerError;
use crate::timers::retry::{Authority, Completion, RetrySlot, RetryWrite};
use crate::timers::scheduler::{Inserted, TriggerScheduler};
use crate::timers::segment::get_or_create_segment;
use crate::timers::store::SegmentVersion;
use crate::timers::store::TriggerStore;
use crate::timers::{
    DELETE_CONCURRENCY, PendingTimer, TimerRequest, TimerSemaphores, TimerType, Trigger, TriggerId,
};
use async_stream::stream;
use educe::Educe;
use futures::{Stream, StreamExt, TryFutureExt, TryStreamExt, stream, try_join};
pub use inner::TimerManagerInner;
use smallvec::SmallVec;
use std::sync::Arc;
use tokio::sync::watch;
use tokio::task::coop::cooperative;
use tokio_stream::wrappers::ReceiverStream;
use tracing::Span;

const RETRY: TimerType = TimerType::DeferredTimer;

/// The store and telemetry for one timer manager.
#[derive(Clone)]
pub struct TimerManagerConfig<T> {
    /// Persistent storage backend for timer triggers.
    pub store: T,
    /// Partition-scoped telemetry sender for timer lifecycle events.
    pub telemetry: TelemetryPartitionSender,
    /// Consumer group ID used as the `source` field in telemetry events.
    pub source: Arc<str>,
}

/// Schedules and delivers the timers of one segment.
#[derive(Educe)]
#[educe(Debug(bound = ""), Clone(bound()))]
pub struct TimerManager<T: TriggerStore>(#[educe(Debug(ignore))] Arc<TimerManagerInner<T>>);

impl<T: TriggerStore> TimerManager<T> {
    /// Opens the segment and starts the scheduler. A closed semaphore ends
    /// the stream. The scheduler serves commands until the cancellation phase.
    ///
    /// # Errors
    ///
    /// Returns an error if the store cannot read or create the segment.
    pub async fn new(
        config: TimerManagerConfig<T>,
        heartbeats: HeartbeatRegistry,
        shutdown_rx: watch::Receiver<ShutdownPhase>,
        semaphores: Arc<TimerSemaphores>,
    ) -> Result<(impl Stream<Item = PendingTimer<T>> + use<T>, Self), TimerManagerError<T::Error>>
    {
        let segment = get_or_create_segment(&config.store).await?;
        let version = segment.version();

        let (trigger_rx, scheduler) =
            TriggerScheduler::new(config.store.clone(), segment, &heartbeats, shutdown_rx);
        let manager = Self::assemble(config, scheduler, version);
        let cloned_manager = manager.clone();

        let timer_stream = stream! {
            let mut receiver = ReceiverStream::new(trigger_rx);
            while let Some(trigger) = receiver.next().await {
                let semaphore = semaphores[trigger.timer_type as usize].clone();
                let Ok(permit) = semaphore.acquire_owned().await else {
                    break;
                };
                yield PendingTimer::new(trigger, cloned_manager.clone(), permit);
            }
        };

        Ok((timer_stream, manager))
    }

    /// Builds a manager over a scheduler handle.
    pub(in crate::timers) fn assemble(
        config: TimerManagerConfig<T>,
        scheduler: TriggerScheduler<T::Error>,
        version: SegmentVersion,
    ) -> Self {
        Self(Arc::new(TimerManagerInner {
            store: config.store,
            scheduler,
            telemetry: config.telemetry,
            source: config.source,
            version,
        }))
    }

    /// Lists stored and queued times. A delivery in progress appears only
    /// when another attempt waits at the same time.
    ///
    /// # Errors
    ///
    /// Returns an error if the store or scheduler cannot list the timers.
    pub async fn scheduled_times(
        &self,
        key: &Key,
        timer_type: TimerType,
    ) -> Result<Vec<CompactDateTime>, TimerManagerError<T::Error>> {
        let stored = self
            .0
            .store
            .get_key_times(timer_type, key)
            .map_err(TimerManagerError::Store)
            .try_collect::<Vec<_>>();
        let listed = self.0.scheduler.list(key.clone(), timer_type).err_into();
        let (mut times, listed) = try_join!(stored, listed)?;

        times.extend(listed.iter().map(|&(time, _)| time));
        times.retain(|&time| !listed.contains(&(time, Listed::Firing { again: false })));
        times.sort_unstable();
        times.dedup();
        Ok(times)
    }

    /// Queues a timer. A waiting attempt keeps its tag. A timer that the
    /// handler schedules during its own delivery fires again after commit.
    ///
    /// # Errors
    ///
    /// Returns an error if the scheduler or store cannot add the timer.
    pub async fn schedule(&self, request: TimerRequest) -> Result<(), TimerManagerError<T::Error>> {
        self.schedule_trigger(request.into_trigger()).await
    }

    /// Schedules `trigger`, with its tag unless an attempt waits.
    pub(crate) async fn schedule_trigger(
        &self,
        trigger: Trigger,
    ) -> Result<(), TimerManagerError<T::Error>> {
        let inner = &self.0;
        let Inserted {
            trigger,
            ticket,
            idle,
        } = inner.scheduler.insert(trigger, Insert::Schedule).await?;
        ticket
            .run(inner.store.add_trigger(trigger.clone()))
            .await
            .map_err(TimerManagerError::Store)?;
        // A timer that waits or runs was already scheduled.
        if idle {
            inner.scheduled(&trigger);
        }
        Ok(())
    }

    /// Cancels a waiting attempt. A delivery in progress keeps its row.
    ///
    /// # Errors
    ///
    /// Returns an error if the scheduler or store cannot remove the timer.
    pub async fn unschedule(
        &self,
        key: &Key,
        time: CompactDateTime,
        timer_type: TimerType,
    ) -> Result<(), TimerManagerError<T::Error>> {
        if self.0.remove(key, time, timer_type).await? {
            self.0.cancelled(key, time, timer_type);
        }
        Ok(())
    }

    /// Cancels all waiting attempts of one key and type.
    ///
    /// # Errors
    ///
    /// Returns an error if the scheduler or store cannot remove a timer.
    pub async fn unschedule_all(
        &self,
        key: &Key,
        timer_type: TimerType,
    ) -> Result<(), TimerManagerError<T::Error>> {
        self.unschedule_except(key, timer_type, SmallVec::new())
            .await
    }

    /// Cancels waiting attempts except those at the supplied times.
    pub(crate) async fn unschedule_except(
        &self,
        key: &Key,
        timer_type: TimerType,
        kept: SmallVec<[CompactDateTime; 1]>,
    ) -> Result<(), TimerManagerError<T::Error>> {
        let inner = &self.0;
        let (ticket, spared) = inner
            .scheduler
            .unschedule_all(key.clone(), timer_type, kept)
            .await?;

        // The read runs in the operation, so it sees the rows of the
        // operations before it on the key and type.
        let deletes = async {
            let mut times: Vec<_> = inner
                .store
                .get_key_times(timer_type, key)
                .try_collect()
                .await?;
            times.retain(|time| !spared.times.contains(time));
            for original in spared.originals {
                inner.store.add_trigger(original).await?;
            }
            stream::iter(times.iter().copied())
                .map(|time| cooperative(inner.store.remove_trigger(key, time, timer_type)))
                .buffer_unordered(DELETE_CONCURRENCY)
                .try_collect::<()>()
                .await?;
            Ok(times)
        };
        let times = ticket
            .run(deletes)
            .await
            .map_err(TimerManagerError::Store)?;
        for time in times {
            inner.cancelled(key, time, timer_type);
        }
        Ok(())
    }

    /// Stores the new timer before it deletes other times for this key and
    /// type. After a crash both timers can remain.
    ///
    /// # Errors
    ///
    /// Returns an error if the scheduler or store cannot replace the timers.
    pub async fn clear_and_schedule(
        &self,
        request: TimerRequest,
    ) -> Result<(), TimerManagerError<T::Error>> {
        if request.timer_type == RETRY {
            let slot = self.retry_slot(&request.key).await?;
            self.0
                .install_retry(request.into_trigger(), slot.as_ref(), None)
                .await?;
            return Ok(());
        }
        let inner = &self.0;
        let Inserted {
            trigger, ticket, ..
        } = inner
            .scheduler
            .insert(request.into_trigger(), Insert::Clear)
            .await?;
        let replaced = ticket
            .run(inner.store.clear_and_schedule(trigger.clone()))
            .await
            .map_err(TimerManagerError::Store)?;
        for time in replaced {
            inner.cancelled(&trigger.key, time, trigger.timer_type);
        }
        inner.scheduled(&trigger);
        Ok(())
    }

    /// Inspect the whole slot. A partial move can change the time as well as
    /// the tag.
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
        self.0.install_retry(trigger, old, completion).await
    }

    /// A state commit on drain needs proof in the original slot.
    pub(crate) async fn keep_retry(
        &self,
        slot: &RetrySlot,
        completion: Completion,
        expires: CompactDateTime,
    ) -> Result<(), TimerManagerError<T::Error>> {
        if expires < slot.expires
            || !slot.matches(completion.retry)
            || !matches!(completion.authority, Authority::State(_))
            || completion.successor.is_some()
            || slot.expires <= CompactDateTime::now()?
        {
            return Err(TimerManagerError::InvalidRetry);
        }
        let retained = RetrySlot {
            trigger: slot.trigger.clone(),
            completion: Some(completion),
            expires,
        };
        if expires > slot.expires {
            // Extend the wakeup before the slot can promise a later deadline.
            self.store()
                .write_retry(&retained, RetryWrite::Repair(slot.trigger.time))
                .await
                .map_err(TimerManagerError::Store)?;
        }
        self.store()
            .write_retry(&retained, RetryWrite::Keep)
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
        self.0
            .move_retry(slot, RetryWrite::Repair(stale.time))
            .await
    }

    /// Retire a confirmed drain during admission, before the retry fires.
    pub(crate) async fn retire_retry(
        &self,
        key: &Key,
        retry: TimerEventRef,
    ) -> Result<(), TimerManagerError<T::Error>> {
        let id = TriggerId::new(key, retry.time, RETRY);
        let ticket = self
            .0
            .scheduler
            .unschedule(id)
            .await?
            .ok_or(TimerManagerError::InvalidRetry)?;
        ticket
            .run(self.store().remove_retry(key, retry.time))
            .await
            .map_err(TimerManagerError::Store)
    }

    /// Starts the pending trigger only if its attempt is still the one that
    /// fires next.
    pub(crate) async fn fire(&self, trigger: &Trigger) -> bool {
        // A scheduler that shut down fires nothing.
        matches!(
            self.0.scheduler.fire(trigger.id(), trigger.tag).await,
            Ok(true)
        )
    }

    /// Commits only the delivery with this tag. A replacement keeps its row.
    pub(crate) async fn complete(
        &self,
        key: &Key,
        time: CompactDateTime,
        timer_type: TimerType,
        tag: i32,
    ) -> Result<(), TimerManagerError<T::Error>> {
        let id = TriggerId::new(key, time, timer_type);
        if let Some(ticket) = self.0.scheduler.complete(id, tag).await? {
            ticket
                .run(async {
                    if timer_type == RETRY {
                        self.0.store.remove_retry(key, time).await
                    } else {
                        self.0.store.remove_trigger(key, time, timer_type).await
                    }
                })
                .await
                .map_err(TimerManagerError::Store)?;
        }
        Ok(())
    }

    /// Counts the active timers at the time of the request.
    pub(crate) async fn snapshot(&self) -> Result<TimerSnapshot, TimerManagerError<T::Error>> {
        Ok(self.0.scheduler.snapshot(CompactDateTime::now()?).await?)
    }

    /// Returns the topic and partition that own these timers.
    pub(crate) fn partition(&self) -> (Topic, Partition) {
        self.0.telemetry.source()
    }

    /// The store of this assignment. Its clones share cached state.
    pub(crate) fn store(&self) -> &T {
        &self.0.store
    }

    /// The segment version that the acquisition of the partition read.
    pub(crate) fn version(&self) -> SegmentVersion {
        self.0.version
    }

    /// Writes the new version. The acquisition version stays the same.
    pub(crate) async fn raise_version(
        &self,
        version: SegmentVersion,
    ) -> Result<(), TimerManagerError<T::Error>> {
        (self.0.store.update_segment_version(version).await).map_err(TimerManagerError::Store)
    }

    /// Aborts a timer delivery, or its delivered attempt with `tag` that
    /// never fired.
    ///
    /// Never deletes the timer from persistent storage: an aborted timer
    /// fires again after a restart.
    pub(crate) fn abort(&self, key: &Key, time: CompactDateTime, timer_type: TimerType, tag: i32) {
        let id = TriggerId::new(key, time, timer_type);
        self.0.scheduler.abort(id, tag);
    }

    /// A transfer can stop after the slab delete. In that case the key
    /// index still identifies the pending delivery.
    pub(crate) async fn pending_application_timer(
        &self,
        key: &Key,
        time: CompactDateTime,
    ) -> Result<Option<Trigger>, TimerManagerError<T::Error>> {
        let id = TriggerId::new(key, time, TimerType::Application);
        match self.0.scheduler.slab_row(id).await? {
            SlabRow::Waiting(trigger) => Ok(Some(trigger)),
            SlabRow::Absent | SlabRow::Unknown => self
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

    /// Retires a committed attempt and keeps the key row's replacement.
    ///
    /// A replacement in the key row gets its slab row back and waits to fire.
    /// Otherwise the committed attempt's rows and memory go.
    pub(crate) async fn retire_committed(
        &self,
        key: &Key,
        timer: TimerEventRef,
    ) -> Result<(), TimerManagerError<T::Error>> {
        self.0.retire_committed(key, timer).await
    }
}

#[cfg(test)]
mod tests;
