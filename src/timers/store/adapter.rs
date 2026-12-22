//! Coordinate the key and slab indexes of a timer store.

use crate::Key;
use crate::timers::DELETE_CONCURRENCY;
use crate::timers::TimerType;
use crate::timers::Trigger;
use crate::timers::datetime::CompactDateTime;
use crate::timers::duration::CompactDuration;
use crate::timers::retry::{RetrySlot, RetryWrite};
use crate::timers::slab::{Slab, SlabId};
use crate::timers::store::operations::TriggerOperations;
use crate::timers::store::{Segment, SegmentId, SegmentVersion, StoredSegment, TriggerStore};
use futures::{Stream, StreamExt, TryStreamExt, stream};
use smallvec::SmallVec;
use std::future::Future;
use std::ops::RangeInclusive;
use std::sync::Arc;
use tokio::try_join;
use tracing::{debug, instrument};

/// A handle to both trigger indexes and the optional deferred timer queue.
#[derive(Clone)]
pub struct TableAdapter<T: TriggerOperations> {
    tables: Arc<Tables<T>>,
}

#[derive(Clone)]
struct Tables<T: TriggerOperations> {
    operations: T,
    queue: Option<T::Queue>,
}

impl<T: TriggerOperations> TableAdapter<T> {
    /// Creates a store without a deferred timer queue.
    pub fn new(operations: T) -> Self {
        Self {
            tables: Arc::new(Tables {
                operations,
                queue: None,
            }),
        }
    }

    /// Returns the primitive operations for each table.
    #[must_use]
    pub fn operations(&self) -> &T {
        &self.tables.operations
    }
}

impl<T: TriggerOperations> TriggerStore for TableAdapter<T> {
    type Error = T::Error;
    type Queue = T::Queue;

    fn with_queue(mut self, queue: Self::Queue) -> Self {
        Arc::make_mut(&mut self.tables).queue = Some(queue);
        self
    }

    fn queue(&self) -> Option<&Self::Queue> {
        self.tables.queue.as_ref()
    }

    fn retry_expiry(&self, time: CompactDateTime) -> Result<CompactDateTime, Self::Error> {
        self.operations().retry_expiry(time)
    }

    async fn retry_slot(&self, key: &Key) -> Result<Option<RetrySlot>, Self::Error> {
        self.operations().retry_slot(key).await
    }

    async fn write_retry(&self, slot: &RetrySlot, write: RetryWrite) -> Result<(), Self::Error> {
        let ops = self.operations();
        if matches!(write, RetryWrite::Keep) {
            return ops.write_retry_slot(slot).await;
        }
        let old = write.previous();
        let time = slot.trigger.time;
        let slab = Slab::from_time(self.slab_size(), time);
        let across = old.filter(|&at| Slab::from_time(self.slab_size(), at) != slab);
        let prior = old.filter(|&at| at != time && across.is_none());
        let move_slab = ops.move_retry_slab(slot, slab, prior);

        // Within one slab the old wakeup covers the slot write. Across
        // slabs it must stay until both new entries exist.
        if matches!(write, RetryWrite::Repair(_)) {
            move_slab.await?;
        } else if across.is_some() || old.is_none() {
            try_join!(ops.write_retry_slot(slot), move_slab)?;
        } else {
            ops.write_retry_slot(slot).await?;
            move_slab.await?;
        }
        if let Some(at) = across {
            let old_slab = Slab::from_time(self.slab_size(), at);
            ops.delete_slab_trigger(&old_slab, TimerType::DeferredTimer, &slot.trigger.key, at)
                .await?;
        }
        Ok(())
    }

    async fn remove_retry(&self, key: &Key, time: CompactDateTime) -> Result<(), Self::Error> {
        let slab = Slab::from_time(self.slab_size(), time);
        try_join!(
            self.operations().delete_retry_slot(key),
            self.operations()
                .delete_slab_trigger(&slab, TimerType::DeferredTimer, key, time),
        )?;
        Ok(())
    }

    fn segment(&self) -> Segment {
        self.operations().segment().clone()
    }

    fn segment_id(&self) -> SegmentId {
        self.operations().segment().id
    }

    fn slab_size(&self) -> CompactDuration {
        self.operations().segment().slab_size
    }

    // ===================================================================
    // Pass-through methods: Delegate directly to operations
    // ===================================================================

    fn get_segment(
        &self,
    ) -> impl Future<Output = Result<Option<StoredSegment>, Self::Error>> + Send {
        self.operations().get_segment()
    }

    fn insert_segment(&self) -> impl Future<Output = Result<(), Self::Error>> + Send {
        self.operations().insert_segment()
    }

    fn update_segment_version(
        &self,
        version: SegmentVersion,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send {
        self.operations().update_segment_version(version)
    }

    fn get_slab_range(
        &self,
        range: RangeInclusive<SlabId>,
    ) -> impl Stream<Item = Result<SlabId, Self::Error>> + Send + use<'_, T> {
        self.operations().get_slab_range(range)
    }

    fn get_slab_triggers_all_types(
        &self,
        slab_id: SlabId,
    ) -> impl Stream<Item = Result<Trigger, Self::Error>> + Send + use<'_, T> {
        let slab = Slab::new(slab_id, self.slab_size());
        self.operations().get_slab_triggers_all_types(slab)
    }

    fn insert_slab(&self, slab: Slab) -> impl Future<Output = Result<(), Self::Error>> + Send {
        self.operations().insert_slab(slab)
    }

    fn delete_slab(&self, slab_id: SlabId) -> impl Future<Output = Result<(), Self::Error>> + Send {
        self.operations().delete_slab(slab_id)
    }

    fn set_slab_watermark(
        &self,
        watermark: Option<SlabId>,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send {
        self.operations().set_slab_watermark(watermark)
    }

    fn batch_insert_slab_with_watermark(
        &self,
        slab: Slab,
        watermark: Option<SlabId>,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send {
        self.operations()
            .batch_insert_slab_with_watermark(slab, watermark)
    }

    fn get_key_times<'a>(
        &'a self,
        timer_type: TimerType,
        key: &'a Key,
    ) -> impl Stream<Item = Result<CompactDateTime, Self::Error>> + Send + use<'a, T> {
        self.operations().get_key_times(timer_type, key)
    }

    fn get_key_triggers<'a>(
        &'a self,
        timer_type: TimerType,
        key: &'a Key,
    ) -> impl Stream<Item = Result<Trigger, Self::Error>> + Send + use<'a, T> {
        self.operations().get_key_triggers(timer_type, key)
    }

    // ===================================================================
    // Coordinated writes: Use try_join! for best-effort dual-table
    // consistency
    // ===================================================================

    #[instrument(level = "debug", skip(self, trigger), err(level = "warn"))]
    async fn add_trigger(&self, trigger: Trigger) -> Result<(), Self::Error> {
        let slab = Slab::from_time(self.slab_size(), trigger.time);
        // Coordinate the two trigger-row writes; slab metadata is owned by
        // the scheduler actor (which short-circuits the round-trip when the
        // slab is already known).
        try_join!(
            self.operations().insert_slab_trigger(slab, trigger.clone()),
            self.operations().upsert_key_trigger(trigger),
        )?;
        Ok(())
    }

    async fn insert_slab_trigger(&self, trigger: Trigger) -> Result<(), Self::Error> {
        self.operations()
            .insert_slab_trigger(Slab::from_time(self.slab_size(), trigger.time), trigger)
            .await
    }

    #[instrument(level = "debug", skip(self), err(level = "warn"))]
    async fn remove_trigger(
        &self,
        key: &Key,
        time: CompactDateTime,
        timer_type: TimerType,
    ) -> Result<(), Self::Error> {
        let slab = Slab::from_time(self.slab_size(), time);
        // A retry finds an interrupted transfer through the slab. Delete the
        // key first so a restart cannot list a timer with no wakeup.
        let key_row = self.operations().delete_key_trigger(timer_type, key, time);
        let wakeup = self
            .operations()
            .delete_slab_trigger(&slab, timer_type, key, time);
        if timer_type.is_application() {
            key_row.await?;
            wakeup.await
        } else {
            try_join!(key_row, wakeup)?;
            Ok(())
        }
    }

    async fn current_trigger(
        &self,
        key: &Key,
        time: CompactDateTime,
        timer_type: TimerType,
    ) -> Result<Option<Trigger>, Self::Error> {
        self.operations()
            .current_trigger(key, time, timer_type)
            .await
    }

    #[instrument(level = "debug", skip(self, trigger), err(level = "warn"))]
    async fn clear_and_schedule(
        &self,
        trigger: Trigger,
    ) -> Result<SmallVec<[CompactDateTime; 1]>, Self::Error> {
        // INVARIANT (at-least-once delivery): Write new timer FIRST, then
        // delete old entries. If crash occurs after writing new but before
        // deleting old, both timers exist (may fire twice). If we deleted
        // first and crashed, timer would be lost (never fires). The ordering
        // below enforces: Step 1 (write new) completes before Step 2 (delete
        // old).

        let slab_size = self.slab_size();
        let new_slab = Slab::from_time(slab_size, trigger.time);
        let key = trigger.key.clone();
        let timer_type = trigger.timer_type;

        // Step 1 (DUAL-INDEX WRITE): write the new timer to both indices in
        // parallel. `clear_and_schedule_key` atomically clears the key index
        // entry and returns the old trigger times it replaced — no separate
        // pre-read needed. The key index uses the Cassandra singleton-slot
        // optimisation: a single atomic op DELETEs all clustering rows and
        // UPDATEs the static slot, so singleton→singleton replacement
        // creates zero tombstones.
        let ((), old_times) = try_join!(
            self.operations()
                .insert_slab_trigger(new_slab, trigger.clone()),
            self.operations().clear_and_schedule_key(trigger),
        )?;

        debug!(
            key = %key,
            timer_type = ?timer_type,
            old_entry_count = old_times.len(),
            "clear_and_schedule: new timer written to slab + key indices; proceeding to delete old slab entries"
        );

        // Step 2: Delete old entries from slab index only.
        // Key index was already cleared atomically in Step 1.
        // INVARIANT (at-least-once): This runs AFTER Step 1 completes, so
        // the new timer is guaranteed to exist before old entries are removed.
        // Each delete targets a different clustering row, so concurrent deletes
        // to the same partition are safe.
        stream::iter(old_times.iter().copied())
            .map(|old_time| {
                let old_slab = Slab::from_time(slab_size, old_time);
                let ops = self.operations();
                let key = &key;
                async move {
                    debug!(
                        key = %key,
                        timer_type = ?timer_type,
                        old_time = ?old_time,
                        old_slab_id = ?old_slab.id(),
                        "clear_and_schedule: deleting old slab entry"
                    );
                    ops.delete_slab_trigger(&old_slab, timer_type, key, old_time)
                        .await
                }
            })
            .buffer_unordered(DELETE_CONCURRENCY)
            .try_collect::<()>()
            .await?;

        debug!(
            key = %key,
            timer_type = ?timer_type,
            deleted_count = old_times.len(),
            "clear_and_schedule: complete"
        );

        Ok(old_times)
    }
}
