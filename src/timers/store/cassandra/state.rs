//! The `state` column domain model and per-partition cache.
//!
//! The V3 schema stores a `state` static map column alongside clustering rows.
//! Each `(key, timer_type)` entry in that map is a `key_timer_state` UDT,
//! represented here as [`TimerState`]. Reading this single column tells the
//! store how many timers exist for a key without touching the clustering rows
//! at all — the common single-timer path never issues a clustering scan.
//!
//! The in-memory cache keeps the resolved state hot between operations and
//! orders the operations of each `(key, timer_type)`. An operation takes the
//! state out of the cache with `take_state`, and puts the new state back when
//! its write succeeds. Callers clone the handle out of the cache before they
//! await the lock, so no `quick_cache` shard lock is held across an await.

use crate::Key;
use crate::timers::TimerType;
use crate::timers::datetime::CompactDateTime;
use crate::timers::store::cassandra::error::CassandraTriggerStoreError;
use quick_cache::sync::Cache;
use scylla::_macro_internal::{CellWriter, ColumnType, WrittenCellProof};
use scylla::deserialize::value::DeserializeValue;
use scylla::deserialize::{DeserializationError, FrameSlice, TypeCheckError};
use scylla::serialize::SerializationError;
use scylla::serialize::value::SerializeValue;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard};

/// Cache key for the per-partition timer state cache.
pub(super) type StateCacheKey = (Key, TimerType);

/// A single clustering-row entry passed to `batch_promote_and_set_overflow`.
#[derive(Debug)]
pub(super) struct ClusteringEntry<'a> {
    pub(super) time: CompactDateTime,
    pub(super) span: &'a HashMap<String, String>,
    pub(super) tag: i32,
}

/// A clustering row read by `peek_key_triggers`: trigger time, span, and tag.
pub(super) type PeekedTrigger = (CompactDateTime, HashMap<String, String>, Option<i32>);

/// Capacity for the per-partition state cache.
///
/// Sized to hold the active working set of keys within a single partition.
/// Cache misses fall back to a DB read, so undersizing only costs an extra
/// query. On eviction of a hot key, the placeholder guard mechanism in
/// `quick_cache` ensures the next two concurrent accessors still serialize
/// correctly via the re-created mutex.
pub(super) const STATE_CACHE_CAPACITY: usize = 8_192;

/// The timer state that memory knows for one `(key, timer_type)`, and the lock
/// that orders its operations. It holds no state when the stored one is not
/// known.
pub(super) type CachedState = Arc<AsyncMutex<Option<TimerState>>>;

/// The lock of a [`CachedState`] whose state an operation took.
///
/// The cache holds no state until [`Self::put`]. So a write that fails, or
/// whose caller stops, never leaves a state that the write made old. The next
/// operation reads the stored state again.
#[must_use]
pub(super) struct StateSlot(OwnedMutexGuard<Option<TimerState>>);

impl StateSlot {
    /// Locks `cached` and takes out its state, if it holds one.
    pub(super) async fn take(cached: CachedState) -> (Option<TimerState>, Self) {
        let mut guard = cached.lock_owned().await;
        (guard.take(), Self(guard))
    }

    /// Caches `state`, which the store holds now, and releases the lock.
    pub(super) fn put(mut self, state: TimerState) {
        *self.0 = Some(state);
    }
}

/// Timer data for a single inlined timer.
///
/// This is the resolved domain type for a key with exactly one timer.
/// The `tag` field preserves the queued attempt identity from the `Trigger`.
/// Pre-migration rows have `tag = NULL` which normalises to `0`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InlineTimer {
    /// Timer trigger time.
    pub time: CompactDateTime,
    /// OpenTelemetry span context for trace continuity.
    pub span: HashMap<String, String>,
    /// Queued attempt identity. `0` for pre-migration rows (tag column absent).
    pub tag: i32,
}

/// Resolved three-state enum for a `(key, timer_type)` pair within a partition.
///
/// Determined by reading the `state` static map column:
/// - No map entry → `Absent` (post-V3: unambiguously 0 timers)
/// - `inline = true` with valid time → `Inline` (exactly 1 timer, stored in
///   state column)
/// - `inline = false/null` or corrupt data → `Overflow` (>1 timers, stored in
///   clustering rows)
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TimerState {
    /// 0 timers for this key/type. Post-V3, `None` → `Absent` is
    /// unambiguous: no clustering rows exist.
    Absent,
    /// Exactly one timer, stored inline in the state column.
    Inline(InlineTimer),
    /// Multiple timers exist; stored in clustering rows.
    Overflow,
}

/// Cassandra UDT serde type for `key_timer_state`.
///
/// Private implementation detail of the `TimerState` serde impls.
#[derive(Clone, Debug, scylla::DeserializeValue, scylla::SerializeValue)]
struct RawTimerState {
    /// `true` = inline data present; `false`/`null` = overflow marker.
    inline: Option<bool>,
    /// Timer time (present only when `inline = true`).
    time: Option<CompactDateTime>,
    /// Span context (present only when `inline = true`).
    span: Option<HashMap<String, String>>,
    /// Queued attempt identity (added by the `20260506_add_tag` migration).
    /// `None` for rows written before migration; normalised to `0`.
    tag: Option<i32>,
}

impl From<PeekedTrigger> for InlineTimer {
    fn from((time, span, tag): PeekedTrigger) -> Self {
        Self {
            time,
            span,
            tag: tag.unwrap_or(0_i32),
        }
    }
}

impl SerializeValue for TimerState {
    fn serialize<'b>(
        &self,
        typ: &ColumnType,
        writer: CellWriter<'b>,
    ) -> Result<WrittenCellProof<'b>, SerializationError> {
        let raw = match self {
            Self::Inline(timer) => RawTimerState {
                inline: Some(true),
                time: Some(timer.time),
                span: Some(timer.span.clone()),
                tag: Some(timer.tag),
            },
            Self::Overflow => RawTimerState {
                inline: Some(false),
                time: None,
                span: None,
                tag: None,
            },
            Self::Absent => {
                return Err(SerializationError::new(
                    CassandraTriggerStoreError::AbsentStateNotSerializable,
                ));
            }
        };
        raw.serialize(typ, writer)
    }
}

impl<'frame, 'metadata> DeserializeValue<'frame, 'metadata> for TimerState {
    fn type_check(typ: &ColumnType) -> Result<(), TypeCheckError> {
        <RawTimerState as DeserializeValue>::type_check(typ)
    }

    fn deserialize(
        typ: &'metadata ColumnType<'metadata>,
        v: Option<FrameSlice<'frame>>,
    ) -> Result<Self, DeserializationError> {
        let raw = RawTimerState::deserialize(typ, v)?;
        if raw.inline.unwrap_or_default() {
            match raw.time {
                Some(time) => Ok(Self::Inline(InlineTimer {
                    time,
                    span: raw.span.unwrap_or_default(),
                    tag: raw.tag.unwrap_or(0_i32),
                })),
                None => Ok(Self::Overflow),
            }
        } else {
            Ok(Self::Overflow)
        }
    }
}

/// Creates a new state cache with the standard capacity.
pub(super) fn new_state_cache() -> Arc<Cache<StateCacheKey, CachedState>> {
    Arc::new(Cache::new(STATE_CACHE_CAPACITY))
}
