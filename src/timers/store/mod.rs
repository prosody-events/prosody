//! Persistent storage abstraction for timer data.
//!
//! This module defines the [`TriggerStore`] trait and supporting types for
//! persisting and querying timer events. Timer data is organized into
//! segments and time-based slabs, and indexed both by time and by key,
//! enabling efficient range and entity lookups.
//!
//! # Architecture
//!
//! ```text
//! Segment (partition of timers by consumer group)
//! ├── Slabs (time-based partitions for efficient queries)
//! │   └── Triggers (individual timer events)
//! └── Key Index (fast lookup by key)
//!     └── Times (scheduled times for each key)
//! ```
//!
//! The default in-memory implementation [`memory::InMemoryTriggerStore`] is
//! suitable for testing and development. Production storage backends can
//! implement the same trait to provide durability.

use crate::error::{ClassifyError, ErrorCategory};
use crate::timers::datetime::CompactDateTime;
use crate::timers::duration::CompactDuration;
use crate::timers::slab::{Slab, SlabId};
use crate::timers::{TimerType, Trigger};
use crate::{Key, Partition, Topic};
use educe::Educe;
use futures::Stream;
use opentelemetry::Context;
use smallvec::SmallVec;
use std::cmp::Ordering;
use std::error::Error;
use std::fmt;
use std::future::Future;
use std::ops::RangeInclusive;
use uuid::Uuid;

/// Cassandra-based persistent storage implementation.
pub mod cassandra;
pub mod memory;

/// Internal primitive operations trait.
///
/// The trait itself is `pub` to satisfy Rust's visibility rules (used in public
/// `TableAdapter`), but is not re-exported, keeping it effectively internal.
pub mod operations;

/// TableAdapter struct for composing TriggerOperations into TriggerStore.
///
/// This module is public to allow returning concrete `TableAdapter<T>` types
/// from factory functions, but it's not re-exported at the crate root.
pub mod adapter;

#[cfg(test)]
/// Comprehensive test suite for [`TriggerStore`] implementations.
pub mod tests;

/// Durable layout of the partition stores: timers and keyed-state markers.
///
/// Unknown versions prevent acquisition. Acquisition migrates every older
/// version to V5, and new segments start at V5, so a partition holds one
/// layout and one commit rule. Each assignment then raises its segment to V6
/// after it reads `pending_sends`, and nothing lowers a version.
/// - V1: Legacy schema without `timer_type` field
/// - V2: Schema with `timer_type` field; `state` MAP may be absent for
///   pre-migration keys (ambiguous: 0 timers or clustering-only data)
/// - V3: Post-migration schema; `state` MAP is always populated, so NULL
///   unambiguously means 0 timers
#[repr(i8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum SegmentVersion {
    /// V1 schema without `timer_type` field.
    V1 = 1,
    /// V2 schema with `timer_type` field.
    V2 = 2,
    /// V3 schema: all keys have state entries backfilled; NULL = new key.
    V3 = 3,
    /// Collection promotes commit events. No operation arms `StateRecovery`.
    V4 = 4,
    /// A keyed-state Committed or Staged row can name every message of a
    /// run. A release that does not know V5 refuses the partition, because
    /// it would see only the first message of a run as saved.
    V5 = 5,
    /// The segment can have pending sends. A release that does not know
    /// V6 refuses the partition, because it would ignore a decided batch.
    V6 = 6,
}

impl From<SegmentVersion> for i8 {
    fn from(version: SegmentVersion) -> Self {
        version as i8
    }
}

impl TryFrom<i8> for SegmentVersion {
    type Error = InvalidSegmentVersionError;

    fn try_from(value: i8) -> Result<Self, Self::Error> {
        match value {
            1 => Ok(Self::V1),
            2 => Ok(Self::V2),
            3 => Ok(Self::V3),
            4 => Ok(Self::V4),
            5 => Ok(Self::V5),
            6 => Ok(Self::V6),
            _ => Err(InvalidSegmentVersionError(value)),
        }
    }
}

/// Error returned when trying to convert an invalid i8 value to
/// [`SegmentVersion`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InvalidSegmentVersionError(i8);

impl fmt::Display for InvalidSegmentVersionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "the partition has timer segment version {}, and this release knows versions 1 to 6. \
             A newer release of Prosody wrote it, or the row is corrupt. Upgrade this consumer to \
             the release that the other consumers of its group run",
            self.0
        )
    }
}

impl Error for InvalidSegmentVersionError {}

impl ClassifyError for InvalidSegmentVersionError {
    fn classify_error(&self) -> ErrorCategory {
        // A value outside 1 to 6 comes from corrupt data or from a newer
        // release. A retry cannot fix it.
        ErrorCategory::Terminal
    }
}

/// V1 trigger representation without timer type field.
///
/// Used during migration to represent triggers from v1 schema tables.
/// V1 triggers are identified solely by (key, time) without a type field.
/// This is a simple data bag for temporary migration use.
#[derive(Clone, Debug, Educe)]
#[educe(PartialEq, Eq, Hash)]
pub struct TriggerV1 {
    /// Entity key identifying what this timer belongs to.
    pub key: Key,

    /// When this timer should execute.
    pub time: CompactDateTime,

    /// Scheduling-time trace context for distributed observability.
    #[educe(PartialEq(ignore), Hash(ignore))]
    pub context: Context,
}

impl PartialOrd for TriggerV1 {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for TriggerV1 {
    fn cmp(&self, other: &Self) -> Ordering {
        // Compare by (key, time) tuple, ignoring the trace context
        (&self.key, &self.time).cmp(&(&other.key, &other.time))
    }
}

/// Unique identifier for a timer segment.
///
/// Segments partition timers by logical grouping (for example, by consumer
/// group or application instance). Each segment has its own time-based slab
/// configuration.
pub type SegmentId = Uuid;

/// Configuration for a timer segment.
///
/// Each segment has:
/// - `id`: its unique [`Uuid`]
/// - `name`: a human-readable identifier
/// - `slab_size`: the duration of each time-based partition (slab)
/// - `version`: schema version (V1 or V2)
#[derive(Clone, Debug)]
pub struct Segment {
    /// Unique segment identifier.
    pub id: SegmentId,

    /// Human-readable name for monitoring and debugging.
    pub name: String,

    /// Duration of a time-based slab in this segment.
    pub slab_size: CompactDuration,

    /// Schema version determining the table schema.
    pub version: SegmentVersion,
}

impl Segment {
    /// Canonical per-Kafka-partition segment, layout V5. The name is
    /// `{group}:{topic}/{partition}`, and the id is `UUIDv5(NAMESPACE_URL,
    /// name)`. Both are frozen on-disk contracts, checked by
    /// `segment_ids_frozen`.
    ///
    /// The partition loop creates this segment once at acquisition.
    /// State admission receives the resulting trigger store.
    #[must_use]
    pub fn for_partition(
        group_id: &str,
        topic: Topic,
        partition: Partition,
        slab_size: CompactDuration,
    ) -> Self {
        let name = format!("{group_id}:{topic}/{partition}");
        Self {
            id: Uuid::new_v5(&Uuid::NAMESPACE_URL, name.as_bytes()),
            name,
            slab_size,
            version: SegmentVersion::V5,
        }
    }
}

/// A [`Segment`] as persisted, with its slab watermark.
///
/// The watermark is a slab id in the segment slab size. Invariant I1: when the
/// watermark is set, every slab row of the segment has a higher slab id. A
/// caller of [`StoredSegment::new`] must keep I1. A slab-size
/// change converts the watermark to the new slab size. The old slab rows start
/// at or after the end of the watermark slab. The new watermark is one below
/// the new slab that holds that time.
#[derive(Clone, Debug)]
pub struct StoredSegment {
    segment: Segment,
    slab_watermark: Option<SlabId>,
}

impl StoredSegment {
    /// Pairs a segment with the slab watermark read from the same row.
    ///
    /// It is public so that a [`TriggerStore`] outside the crate can build one.
    #[must_use]
    pub fn new(segment: Segment, slab_watermark: Option<SlabId>) -> Self {
        Self {
            segment,
            slab_watermark,
        }
    }

    /// The version of the segment.
    #[must_use]
    pub(crate) fn version(&self) -> SegmentVersion {
        self.segment.version
    }

    /// Splits into the segment and its slab watermark.
    #[must_use]
    pub fn into_parts(self) -> (Segment, Option<SlabId>) {
        (self.segment, self.slab_watermark)
    }

    /// Changes the slab size and converts the watermark to the new size.
    fn resize(self, slab_size: CompactDuration) -> Self {
        let old_slab_size = self.segment.slab_size;
        let slab_watermark = self.slab_watermark.and_then(|watermark| {
            let start = Slab::new(watermark, old_slab_size).next()?.range().start;
            Slab::from_time(slab_size, start).id().checked_sub(1)
        });

        Self {
            segment: Segment {
                slab_size,
                ..self.segment
            },
            slab_watermark,
        }
    }
}

/// A new segment has no slab watermark.
impl From<Segment> for StoredSegment {
    fn from(segment: Segment) -> Self {
        Self::new(segment, None)
    }
}

/// Factory for segment-scoped [`TriggerStore`] instances.
///
/// Holds shared resources and creates per-segment stores; store creation is
/// synchronous. Implementations must ensure that stores minted for the same
/// segment observe each other's durable writes — see each provider's own
/// doc for how (e.g.
/// [`InMemoryTriggerStoreProvider`](memory::InMemoryTriggerStoreProvider),
/// [`CassandraTriggerStoreProvider`](cassandra::CassandraTriggerStoreProvider)).
pub trait TriggerStoreProvider: Clone + Send + Sync + 'static {
    /// The store type created by this provider.
    type Store: TriggerStore;

    /// Creates a store scoped to the specified segment (synchronous, no I/O).
    fn create_store(&self, segment: Segment) -> Self::Store;
}

/// Public trigger storage interface.
///
/// Provides both primitive read operations and coordinated write operations
/// for the V2 schema (with `timer_type` field).
///
/// # Implementation Guide
///
/// Storage backends can implement this trait in two ways:
///
/// 1. **Via `TableAdapter`** (recommended for most backends):
///    - Implement internal `TriggerOperations` trait
///    - Wrap in `TableAdapter<T>` which implements `TriggerStore`
///    - Best-effort consistency using parallel execution
///
/// 2. **Direct implementation** (for transactional backends):
///    - Implement `TriggerStore` directly
///    - Use database transactions for atomic dual-table operations
///    - Provides ACID guarantees
///
/// # Used By
///
/// - `TimerManager` (coordinated writes + key queries)
/// - Slab Loader (segment management + slab queries)
pub trait TriggerStore: Clone + Send + Sync + 'static {
    /// Error type for storage operations.
    type Error: ClassifyError + Error + Send + Sync + 'static;

    // ===================================================================
    // Segment Accessors
    // ===================================================================

    /// Returns the segment this store is scoped to.
    fn segment(&self) -> Segment;

    /// Returns the segment ID this store is scoped to.
    fn segment_id(&self) -> SegmentId;

    /// Returns the slab size for this store's segment.
    fn slab_size(&self) -> CompactDuration;

    // ===================================================================
    // Segment Operations - Used by Loader
    // ===================================================================

    /// Retrieves this store's segment metadata and slab watermark from
    /// persistent storage in one read.
    fn get_segment(
        &self,
    ) -> impl Future<Output = Result<Option<StoredSegment>, Self::Error>> + Send;

    /// Persists this store's segment metadata.
    fn insert_segment(&self) -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// Writes the version of this store's segment. The segment must exist.
    fn update_segment_version(
        &self,
        version: SegmentVersion,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;

    // ===================================================================
    // Slab Query Operations - Used by Loader
    // ===================================================================

    /// Streams slab IDs within a time range for this store's segment.
    fn get_slab_range(
        &self,
        range: RangeInclusive<SlabId>,
    ) -> impl Stream<Item = Result<SlabId, Self::Error>> + Send + use<'_, Self>;

    /// Streams all triggers in a slab across all timer types.
    fn get_slab_triggers_all_types(
        &self,
        slab_id: SlabId,
    ) -> impl Stream<Item = Result<Trigger, Self::Error>> + Send + use<'_, Self>;

    // ===================================================================
    // Slab Metadata Writes - Used by SchedulerActor
    // ===================================================================

    /// Inserts slab metadata (the `(id, slab_id)` clustering row). Used by
    /// the scheduler actor when it observes a slab it has not registered yet
    /// and the slab is above `slab_watermark`. Past-time slabs route through
    /// [`Self::batch_insert_slab_with_watermark`] instead so the slab row
    /// and the watermark lower together atomically.
    fn insert_slab(&self, slab: Slab) -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// Deletes slab metadata (does not delete triggers).
    fn delete_slab(&self, slab_id: SlabId) -> impl Future<Output = Result<(), Self::Error>> + Send;

    // ===================================================================
    // Slab Watermark Operations - Used by SchedulerActor
    // ===================================================================

    /// Persists `slab_watermark` for this segment.
    fn set_slab_watermark(
        &self,
        watermark: Option<SlabId>,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// Atomically inserts a slab clustering row and lowers
    /// `slab_watermark` in one UNLOGGED BATCH on the segment partition.
    fn batch_insert_slab_with_watermark(
        &self,
        slab: Slab,
        watermark: Option<SlabId>,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;

    // ===================================================================
    // Key Query Operations - Used by TimerManager
    // ===================================================================

    /// Streams scheduled times for a key and timer type.
    ///
    /// Returns only timestamps without full trigger metadata.
    /// More efficient than `get_key_triggers` when trace context not needed.
    fn get_key_times<'a>(
        &'a self,
        timer_type: TimerType,
        key: &'a Key,
    ) -> impl Stream<Item = Result<CompactDateTime, Self::Error>> + Send + use<'a, Self>;

    /// Streams full trigger objects for a key and timer type.
    ///
    /// Includes all metadata (key, time, `timer_type`, trace context).
    fn get_key_triggers<'a>(
        &'a self,
        timer_type: TimerType,
        key: &'a Key,
    ) -> impl Stream<Item = Result<Trigger, Self::Error>> + Send + use<'a, Self>;

    // ===================================================================
    // Coordinated Write Operations - Used by TimerManager
    // ===================================================================

    /// Adds a trigger to both slab and key tables.
    ///
    /// Implementations should attempt to keep both tables in sync.
    /// Transactional backends can provide ACID guarantees.
    fn add_trigger(&self, trigger: Trigger)
    -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// Rewrites the slab row from the authoritative key row during retirement.
    fn insert_slab_trigger(
        &self,
        trigger: Trigger,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// Removes a trigger from both slab and key tables.
    fn remove_trigger(
        &self,
        key: &Key,
        time: CompactDateTime,
        timer_type: TimerType,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// Removes the slab row of a timer whose key row is gone.
    fn remove_slab_trigger(
        &self,
        key: &Key,
        time: CompactDateTime,
        timer_type: TimerType,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// Writes the slab row of `trigger`, and replaces every key row of its key
    /// and type with the row of `trigger` in one write.
    ///
    /// This is the core primitive for tombstone-free singleton timer
    /// overwrites. Returns the times of the replaced key rows, without the new
    /// time. Their slab rows stay. The caller deletes them after this write
    /// with [`remove_slab_trigger`](Self::remove_slab_trigger), so a crash between the two can leave both timers but never loses one.
    /// The caller keeps the slab row of a timer whose delivery runs.
    fn replace(
        &self,
        trigger: Trigger,
    ) -> impl Future<Output = Result<SmallVec<[CompactDateTime; 1]>, Self::Error>> + Send;

    // ===================================================================
    // Timer identity read
    // ===================================================================

    /// Reads the authoritative trigger from the key index.
    /// Returns None when the row is absent. Legacy null tags decode as zero.
    /// Clones must share cached state so admission observes every prior write.
    fn current_trigger(
        &self,
        key: &Key,
        time: CompactDateTime,
        timer_type: TimerType,
    ) -> impl Future<Output = Result<Option<Trigger>, Self::Error>> + Send;
}
