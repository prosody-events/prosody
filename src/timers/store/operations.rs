//! Internal trait for primitive storage operations.
//!
//! This module defines the `TriggerOperations` trait used by Cassandra and
//! Memory implementations. Its primitive methods operate on
//! individual tables without coordinating across tables.
//!
//! **Not part of the public API.** Use `TriggerStore` instead.

use crate::Key;
use crate::consumer::middleware::defer::timer::store::TimerDeferStore;
use crate::error::ClassifyError;
use crate::timers::datetime::CompactDateTime;
use crate::timers::retry::RetrySlot;
use crate::timers::slab::{Slab, SlabId};
use crate::timers::store::{Segment, SegmentVersion, StoredSegment};
use crate::timers::{TimerType, Trigger};
use futures::Stream;
use smallvec::SmallVec;
use std::error::Error;
use std::future::Future;
use std::ops::RangeInclusive;

/// Internal trait for primitive storage operations.
///
/// This trait provides primitive methods that operate on individual
/// tables without coordinating across tables. It is the trait bound for
/// `TableAdapter<T>`, which is part of the public API.
///
/// **Users should not implement this trait directly.** Use `TriggerStore`
/// instead.
///
/// # Used by
///
/// - `CassandraTriggerStore` implementation
/// - `InMemoryTriggerStore` implementation
/// - `TableAdapter` to implement `TriggerStore`
///
/// # Visibility
///
/// This trait is `pub` to satisfy Rust's visibility rules (used in public
/// `TableAdapter`), but is not re-exported from `store/mod.rs`, keeping it
/// effectively internal.
pub trait TriggerOperations: Clone + Send + Sync + 'static {
    /// Error type for storage operations.
    type Error: ClassifyError + Error + Send + Sync + 'static;

    /// The deferred timer queue for this backend.
    type Queue: TimerDeferStore;

    /// The expiry of a new retry at this fire time.
    ///
    /// # Errors
    ///
    /// Returns a store error if the deadline exceeds the retention limit.
    fn retry_expiry(&self, time: CompactDateTime) -> Result<CompactDateTime, Self::Error>;

    /// Read the current retry, even when a stale wakeup has a different time.
    fn retry_slot(
        &self,
        key: &Key,
    ) -> impl Future<Output = Result<Option<RetrySlot>, Self::Error>> + Send;

    /// Overwrite the inline retry, including its completion.
    fn write_retry_slot(
        &self,
        slot: &RetrySlot,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// Restore the wakeup and delete an old coordinate in the same slab
    /// atomically.
    fn move_retry_slab(
        &self,
        slot: &RetrySlot,
        slab: Slab,
        old: Option<CompactDateTime>,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// Clear the inline retry after a confirmed drain.
    fn delete_retry_slot(&self, key: &Key) -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// Returns the segment this store is scoped to.
    fn segment(&self) -> &Segment;

    // =========================================================================
    // Segment Operations
    // =========================================================================

    /// Persists this store's segment configuration.
    fn insert_segment(&self) -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// Retrieves this store's segment and slab watermark in one read.
    fn get_segment(
        &self,
    ) -> impl Future<Output = Result<Option<StoredSegment>, Self::Error>> + Send;

    /// Writes the version of this store's segment: the commit point of a
    /// version change.
    fn update_segment_version(
        &self,
        version: SegmentVersion,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// Deletes this store's segment and all associated metadata.
    fn delete_segment(&self) -> impl Future<Output = Result<(), Self::Error>> + Send;

    // =========================================================================
    // Slab Metadata Operations
    // =========================================================================

    /// Lists all slab IDs in this store's segment.
    fn get_slabs(&self) -> impl Stream<Item = Result<SlabId, Self::Error>> + Send + use<'_, Self>;

    /// Lists slab IDs in a specified inclusive range within this store's
    /// segment.
    fn get_slab_range(
        &self,
        range: RangeInclusive<SlabId>,
    ) -> impl Stream<Item = Result<SlabId, Self::Error>> + Send + use<'_, Self>;

    /// Registers (inserts) a slab ID under this store's segment.
    fn insert_slab(&self, slab: Slab) -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// Unregisters (deletes) a slab ID from this store's segment.
    fn delete_slab(&self, slab_id: SlabId) -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// Persists `slab_watermark` for this segment as a single UPDATE.
    ///
    /// Used by the cleanup path to *raise* the watermark when older slabs
    /// have been deleted. The plain `set` path never lowers the watermark
    /// during cleanup — that combined write goes through
    /// [`Self::batch_insert_slab_with_watermark`].
    fn set_slab_watermark(
        &self,
        watermark: Option<SlabId>,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// Atomically inserts a slab clustering row **and** lowers
    /// `slab_watermark` in one UNLOGGED BATCH on the segment partition.
    ///
    /// Used on the past-time insert path — `slab.id() <= current_watermark`.
    /// Atomicity guarantees I1 across crashes: after this returns, either
    /// both writes are visible or neither is.
    fn batch_insert_slab_with_watermark(
        &self,
        slab: Slab,
        watermark: Option<SlabId>,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;

    // =========================================================================
    // Slab Trigger Operations
    // =========================================================================

    /// Streams all triggers of a specific type within a slab's time range.
    fn get_slab_triggers<'a>(
        &'a self,
        slab: &'a Slab,
        timer_type: TimerType,
    ) -> impl Stream<Item = Result<Trigger, Self::Error>> + Send + use<'a, Self>;

    /// Streams ALL triggers within a slab across all timer types.
    fn get_slab_triggers_all_types(
        &self,
        slab: Slab,
    ) -> impl Stream<Item = Result<Trigger, Self::Error>> + Send + use<'_, Self>;

    /// Inserts a trigger into the slab index.
    fn insert_slab_trigger(
        &self,
        slab: Slab,
        trigger: Trigger,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// Deletes a specific trigger from a slab's index.
    fn delete_slab_trigger(
        &self,
        slab: &Slab,
        timer_type: TimerType,
        key: &Key,
        time: CompactDateTime,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// Clears all triggers from a slab's index across ALL timer types.
    fn clear_slab_triggers(
        &self,
        slab: &Slab,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;

    // =========================================================================
    // Key Trigger Operations
    // =========================================================================

    /// Streams all scheduled times for a given key and timer type.
    fn get_key_times<'a>(
        &'a self,
        timer_type: TimerType,
        key: &'a Key,
    ) -> impl Stream<Item = Result<CompactDateTime, Self::Error>> + Send + use<'a, Self>;

    /// Streams all triggers for a given key and timer type.
    fn get_key_triggers<'a>(
        &'a self,
        timer_type: TimerType,
        key: &'a Key,
    ) -> impl Stream<Item = Result<Trigger, Self::Error>> + Send + use<'a, Self>;

    /// Streams ALL triggers for a given key across all timer types.
    fn get_key_triggers_all_types<'a>(
        &'a self,
        key: &'a Key,
    ) -> impl Stream<Item = Result<Trigger, Self::Error>> + Send + use<'a, Self>;

    /// Upserts a trigger into the key-based index.
    ///
    /// The logical identity is `(key, time, timer_type)`. If that identity is
    /// already present, implementations must replace mutable metadata such as
    /// `tag` and span context rather than treating the call as a distinct
    /// timer.
    fn upsert_key_trigger(
        &self,
        trigger: Trigger,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// Deletes a specific trigger from the key-based index.
    fn delete_key_trigger(
        &self,
        timer_type: TimerType,
        key: &Key,
        time: CompactDateTime,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// Clears all triggers for a specific key and timer type.
    fn clear_key_triggers(
        &self,
        timer_type: TimerType,
        key: &Key,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// Atomically clears existing timers and schedules a new one in the key
    /// index.
    ///
    /// This is the key-index-only primitive for tombstone-free singleton
    /// overwrites. For Cassandra, this uses a BATCH to atomically DELETE
    /// clustering rows and UPDATE the static singleton slot. For in-memory
    /// stores, this clears and inserts.
    ///
    /// Returns the old trigger times that were cleared (excluding the new
    /// trigger's own time). Callers use these to clean up the slab index
    /// without a separate pre-read.
    fn clear_and_schedule_key(
        &self,
        trigger: Trigger,
    ) -> impl Future<Output = Result<SmallVec<[CompactDateTime; 1]>, Self::Error>> + Send;

    /// Clears all triggers from the key index for a given key, across ALL timer
    /// types.
    fn clear_key_triggers_all_types(
        &self,
        key: &Key,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// Reads the authoritative trigger from the key index.
    /// Returns `None` for an absent row. Legacy null tags decode as zero.
    fn current_trigger(
        &self,
        key: &Key,
        time: CompactDateTime,
        timer_type: TimerType,
    ) -> impl Future<Output = Result<Option<Trigger>, Self::Error>> + Send;
}
