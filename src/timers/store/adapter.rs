//! Adapts `TriggerOperations` to implement `TriggerStore`.
//!
//! This module provides the `TableAdapter` struct that wraps a type
//! implementing `TriggerOperations` and provides the public `TriggerStore`
//! interface with coordinated dual-table operations.

use crate::Key;
use crate::timers::TimerType;
use crate::timers::Trigger;
use crate::timers::datetime::CompactDateTime;
use crate::timers::duration::CompactDuration;
use crate::timers::slab::{Slab, SlabId};
use crate::timers::store::operations::TriggerOperations;
use crate::timers::store::{Segment, SegmentId, SegmentVersion, StoredSegment, TriggerStore};
use futures::Stream;
use smallvec::SmallVec;
use std::future::Future;
use std::ops::RangeInclusive;
use std::sync::Arc;
use tokio::try_join;
use tracing::instrument;

/// Adapts `TriggerOperations` to implement `TriggerStore`.
///
/// This struct wraps a type implementing `TriggerOperations` and provides the
/// public `TriggerStore` interface with coordinated dual-table operations.
///
/// Uses `Arc` for cheap cloning and best-effort consistency via `try_join!`.
///
/// **Visibility**: `pub` but not re-exported from `store/mod.rs`.
/// Used by factory functions in implementation modules (cassandra/mod.rs,
/// memory.rs) which return concrete `TableAdapter<T>` types.
#[derive(Clone)]
pub struct TableAdapter<T> {
    operations: Arc<T>,
}

impl<T> TableAdapter<T> {
    /// Creates a new `TableAdapter` wrapping the given operations.
    pub fn new(operations: T) -> Self {
        Self {
            operations: Arc::new(operations),
        }
    }

    /// Returns a reference to the underlying operations.
    ///
    /// Provides access to low-level `TriggerOperations` methods for cases
    /// where direct primitive access is needed (e.g., migration, internal
    /// maintenance operations).
    #[must_use]
    pub fn operations(&self) -> &T {
        self.operations.as_ref()
    }
}

/// Implements the public `TriggerStore` interface using internal
/// `TriggerOperations`.
impl<T> TriggerStore for TableAdapter<T>
where
    T: TriggerOperations,
{
    type Error = T::Error;

    // ===================================================================
    // Segment accessors
    // ===================================================================

    fn segment(&self) -> Segment {
        self.operations.segment().clone()
    }

    fn segment_id(&self) -> SegmentId {
        self.operations.segment().id
    }

    fn slab_size(&self) -> CompactDuration {
        self.operations.segment().slab_size
    }

    // ===================================================================
    // Pass-through methods: Delegate directly to operations
    // ===================================================================

    fn get_segment(
        &self,
    ) -> impl Future<Output = Result<Option<StoredSegment>, Self::Error>> + Send {
        self.operations.get_segment()
    }

    fn insert_segment(&self) -> impl Future<Output = Result<(), Self::Error>> + Send {
        self.operations.insert_segment()
    }

    fn update_segment_version(
        &self,
        version: SegmentVersion,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send {
        self.operations.update_segment_version(version)
    }

    fn get_slab_range(
        &self,
        range: RangeInclusive<SlabId>,
    ) -> impl Stream<Item = Result<SlabId, Self::Error>> + Send + use<'_, T> {
        self.operations.get_slab_range(range)
    }

    fn get_slab_triggers_all_types(
        &self,
        slab_id: SlabId,
    ) -> impl Stream<Item = Result<Trigger, Self::Error>> + Send + use<'_, T> {
        let slab = Slab::new(slab_id, self.slab_size());
        self.operations.get_slab_triggers_all_types(slab)
    }

    fn insert_slab(&self, slab: Slab) -> impl Future<Output = Result<(), Self::Error>> + Send {
        self.operations.insert_slab(slab)
    }

    fn delete_slab(&self, slab_id: SlabId) -> impl Future<Output = Result<(), Self::Error>> + Send {
        self.operations.delete_slab(slab_id)
    }

    fn set_slab_watermark(
        &self,
        watermark: Option<SlabId>,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send {
        self.operations.set_slab_watermark(watermark)
    }

    fn batch_insert_slab_with_watermark(
        &self,
        slab: Slab,
        watermark: Option<SlabId>,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send {
        self.operations
            .batch_insert_slab_with_watermark(slab, watermark)
    }

    fn get_key_times<'a>(
        &'a self,
        timer_type: TimerType,
        key: &'a Key,
    ) -> impl Stream<Item = Result<CompactDateTime, Self::Error>> + Send + use<'a, T> {
        self.operations.get_key_times(timer_type, key)
    }

    fn get_key_triggers<'a>(
        &'a self,
        timer_type: TimerType,
        key: &'a Key,
    ) -> impl Stream<Item = Result<Trigger, Self::Error>> + Send + use<'a, T> {
        self.operations.get_key_triggers(timer_type, key)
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
            self.operations.insert_slab_trigger(slab, trigger.clone()),
            self.operations.upsert_key_trigger(trigger),
        )?;
        Ok(())
    }

    async fn insert_slab_trigger(&self, trigger: Trigger) -> Result<(), Self::Error> {
        self.operations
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
        // Coordinate: delete from both tables
        try_join!(
            self.operations
                .delete_slab_trigger(&slab, timer_type, key, time),
            self.operations.delete_key_trigger(timer_type, key, time),
        )?;
        Ok(())
    }

    #[instrument(level = "debug", skip(self), err(level = "warn"))]
    async fn remove_slab_trigger(
        &self,
        key: &Key,
        time: CompactDateTime,
        timer_type: TimerType,
    ) -> Result<(), Self::Error> {
        let slab = Slab::from_time(self.slab_size(), time);
        self.operations
            .delete_slab_trigger(&slab, timer_type, key, time)
            .await
    }

    async fn current_trigger(
        &self,
        key: &Key,
        time: CompactDateTime,
        timer_type: TimerType,
    ) -> Result<Option<Trigger>, Self::Error> {
        self.operations.current_trigger(key, time, timer_type).await
    }

    #[instrument(level = "debug", skip(self, trigger), err(level = "warn"))]
    async fn replace(
        &self,
        trigger: Trigger,
    ) -> Result<SmallVec<[CompactDateTime; 1]>, Self::Error> {
        let slab = Slab::from_time(self.slab_size(), trigger.time);
        let ((), replaced) = try_join!(
            self.operations.insert_slab_trigger(slab, trigger.clone()),
            self.operations.clear_and_schedule_key(trigger),
        )?;
        Ok(replaced)
    }
}
