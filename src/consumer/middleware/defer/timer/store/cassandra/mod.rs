//! Cassandra-backed timer defer store with internal write-through cache.
//!
//! Eliminates tombstone reads by maintaining a `next_timer` static UDT column
//! that always equals the minimum live timer row. `get_next` becomes a single
//! static-column read that resolves on the live tail of the partition
//! (`ORDER BY original_time DESC LIMIT 1`), skipping the FIFO tombstone
//! graveyard at low `original_time`.
//!
//! # Year 2038 Note
//!
//! `original_time` (u32 Unix timestamp) is stored as Cassandra `int` (i32).
//! Post-2038 values appear negative and sort before positive. This only affects
//! keys with timers spanning the 2038 boundary — unrealistic for retry delays.

use crate::cassandra::CassandraStore;
use crate::cassandra::errors::CassandraStoreError;
use crate::consumer::middleware::defer::cache::{AssignmentCache, Cached, SharedCache};
use crate::consumer::middleware::defer::error::CassandraDeferStoreError;
use crate::consumer::middleware::defer::segment::{CassandraSegmentStore, LazySegment};
use crate::consumer::middleware::defer::timer::store::CachedTimerEntry;
use crate::consumer::middleware::defer::timer::store::cassandra::queries::{
    DeferredNextTimer, Queries,
};
use crate::consumer::middleware::defer::timer::store::provider::TimerDeferStoreProvider;
use crate::otel::SpanRelation;
use crate::related_span;
use crate::timers::datetime::CompactDateTime;
use crate::timers::{TimerType, Trigger};
use crate::{Key, Partition, Topic};
use opentelemetry::Context;
use opentelemetry::propagation::{TextMapCompositePropagator, TextMapPropagator};
use scylla::client::session::Session;
use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;
use std::time::Instant;

pub(crate) mod queries;

mod ops;

pub(crate) use ops::DeferredTimers;

/// The `original_time`, `span`, and `tag` of a probed clustering row.
type ProbedRow = (
    Option<CompactDateTime>,
    Option<HashMap<String, String>>,
    Option<i32>,
);

/// The `get_next_static` row: `next_timer`, `retry_count`, and their TTLs.
type StaticRow = (
    Option<DeferredNextTimer>,
    Option<i32>,
    Option<i32>,
    Option<i32>,
);

/// Cassandra-backed timer defer store with internal write-through cache.
///
/// # Storage Model
///
/// - **Partition key**: `(segment_id, key)` where segment = `UUIDv5` of
///   `{topic}/{partition}:{consumer_group}`
/// - **Clustering**: `original_time ASC` for FIFO ordering
/// - **Static columns**: `next_timer frozen<deferred_next_timer>`, `retry_count
///   int`
/// - **Span context**: `frozen<map<text, text>>` on each clustering row (W3C)
/// - **Tag**: `int` on each clustering row, the tag of the deferred timer
/// - **TTL**: Time-based via [`CassandraStore::calculate_ttl()`]
///
/// `next_timer` strictly encodes the minimum live timer (I1). The UDT bundles
/// `time`, `span`, and `tag` atomically so they can never drift (I4).
#[derive(Clone)]
pub struct CassandraTimerDeferStore {
    store: CassandraStore,
    queries: Arc<Queries>,
    segment: LazySegment<CassandraSegmentStore>,
    timer_spans: SpanRelation,
    /// Write-through cache: `key → Option<CachedTimerEntry>`.
    /// `Some(None)` = known-empty; `Some(Some(_))` = live; `None` = unknown.
    cache: AssignmentCache<Option<CachedTimerEntry>>,
}

impl CassandraTimerDeferStore {
    /// Creates a store; segment persisted lazily on first access.
    ///
    /// `cache` is the view of this partition assignment into the shared
    /// write-through cache.
    #[must_use]
    pub(crate) fn new(
        store: CassandraStore,
        queries: Arc<Queries>,
        segment: LazySegment<CassandraSegmentStore>,
        timer_spans: SpanRelation,
        cache: AssignmentCache<Option<CachedTimerEntry>>,
    ) -> Self {
        Self {
            store,
            queries,
            segment,
            timer_spans,
            cache,
        }
    }

    fn session(&self) -> &Session {
        self.store.session()
    }

    fn propagator(&self) -> &TextMapCompositePropagator {
        self.store.propagator()
    }

    async fn segment_id(&self) -> Result<uuid::Uuid, CassandraDeferStoreError> {
        let segment = self.segment.get().await?;
        Ok(segment.id())
    }

    /// Serializes a trigger's span context to W3C trace format for storage.
    fn inject_span_context(&self, trigger: &Trigger) -> HashMap<String, String> {
        self.span_map_from_context(&trigger.context())
    }

    /// Deserializes span context from a span map and creates a linked span.
    fn extract_context(&self, span_map: &HashMap<String, String>) -> Context {
        self.propagator().extract(span_map)
    }

    /// Serializes a cached [`Context`] back into the W3C span-map storage form.
    fn span_map_from_context(&self, context: &Context) -> HashMap<String, String> {
        let mut span_map: HashMap<String, String> = HashMap::with_capacity(2);
        self.propagator().inject_context(context, &mut span_map);
        span_map
    }

    /// Reconstructs the retry trigger from a stored context, carrying the
    /// live reload span.
    ///
    /// The cache stores [`Context`], never [`tracing::Span`] — spans must
    /// finish to flush, so a fresh span is created on every read. Reload time
    /// is dispatch time for a deferred retry: this path never passes through
    /// `set_dispatch_span`, so the `timer_defer.load` span built here per the
    /// configured relation IS the dispatch span, and the trigger carries it
    /// live for the handler. `cached` is `true` when served from the
    /// in-memory write-through cache, `false` on a DB read. The trigger keeps
    /// the stored tag, else it takes a new random tag.
    fn reconstruct_trigger(&self, key: &Key, entry: &CachedTimerEntry, cached: bool) -> Trigger {
        let time = entry.time;
        let span = related_span!(
            self.timer_spans,
            entry.context.clone(),
            "timer_defer.load",
            key = %key,
            timer.fire_time = %time.to_rfc3339(),
            timer.type = ?TimerType::Application,
            cached = cached
        );
        let (key, application) = (key.clone(), TimerType::Application);
        let trigger = match entry.tag {
            Some(tag) => Trigger::with_tag(key, time, application, tag, span.clone()),
            None => Trigger::new(key, time, application, span.clone()),
        };
        trigger.set_span(span);
        trigger
    }

    /// Reads `(next_timer, retry_count)` static columns from the DB.
    ///
    /// Handles legacy partitions (written before the `next_timer` static
    /// column existed): when `next_timer = NULL` but `retry_count != NULL`,
    /// the partition is ambiguous — it could be post-migration orphan
    /// `retry_count` (empty partition) or pre-migration clustering rows with
    /// no cached hint. A `probe_min` disambiguates, and on a hit we fire a
    /// `repair_next_timer` UPDATE so subsequent reads take the fast path.
    async fn read_next_static(
        &self,
        segment_id: &uuid::Uuid,
        key: &Key,
    ) -> Result<Cached<Option<CachedTimerEntry>>, CassandraDeferStoreError> {
        let start = Instant::now();
        let result = self
            .session()
            .execute_unpaged(&self.queries.get_next_static, (segment_id, key.as_ref()))
            .await
            .map_err(CassandraStoreError::from)?;

        let row_opt = result
            .into_rows_result()
            .map_err(CassandraStoreError::from)?
            .maybe_first_row::<StaticRow>()
            .map_err(CassandraStoreError::from)?;

        match row_opt {
            None | Some((None, None, ..)) => Ok(Cached::lasting(None)),
            Some((Some(udt), retry_opt, next_ttl, retry_ttl)) => {
                let entry = CachedTimerEntry {
                    retry_count: retry_opt.and_then(|c| c.try_into().ok()).unwrap_or(0),
                    ..self.udt_to_cache_entry(&udt)
                };
                Ok(Cached::read(Some(entry), start, [next_ttl, retry_ttl]))
            }
            Some((None, Some(rc_raw), _, retry_ttl)) => {
                // The repair writes `next_timer` with at least the base TTL
                // after `start`; `retry_count` keeps its TTL.
                let repaired = self
                    .repair_legacy_partition(segment_id, key, rc_raw)
                    .await?;
                let base_ttl = Some(i32::from(self.store.base_ttl()));
                Ok(Cached::read(repaired, start, [retry_ttl, base_ttl]))
            }
        }
    }

    /// Lazy on-read repair of a legacy partition whose `next_timer` was never
    /// populated. Probes for the minimum live clustering row; on a hit, writes
    /// a reconstructed `DeferredNextTimer` UDT back via an LWW UPDATE and
    /// returns the synthesized entry. On a miss the partition is truly empty
    /// (orphan `retry_count`), and no repair is issued.
    async fn repair_legacy_partition(
        &self,
        segment_id: &uuid::Uuid,
        key: &Key,
        raw_retry_count: i32,
    ) -> Result<Option<CachedTimerEntry>, CassandraDeferStoreError> {
        let probe = self
            .session()
            .execute_unpaged(&self.queries.probe_min, (segment_id, key.as_ref()))
            .await
            .map_err(CassandraStoreError::from)?;

        let row_opt = probe
            .into_rows_result()
            .map_err(CassandraStoreError::from)?
            .maybe_first_row::<ProbedRow>()
            .map_err(CassandraStoreError::from)?;

        let Some((Some(min_time), span_opt, tag)) = row_opt else {
            // No clustering row exists — orphan `retry_count`. `next_timer =
            // NULL` is already the correct state; do not issue a repair.
            return Ok(None);
        };

        let next_udt = DeferredNextTimer {
            time: min_time,
            span: span_opt.unwrap_or_default(),
            tag,
        };

        // Match next_timer's TTL to its referenced clustering row so the static
        // hint cannot expire before the row it points to.
        let ttl = self.store.calculate_ttl(min_time);
        self.session()
            .execute_unpaged(
                &self.queries.repair_next_timer,
                (ttl, &next_udt, segment_id, key.as_ref()),
            )
            .await
            .map_err(CassandraStoreError::from)?;

        Ok(Some(CachedTimerEntry {
            retry_count: raw_retry_count.try_into().unwrap_or(0),
            ..self.udt_to_cache_entry(&next_udt)
        }))
    }

    /// Probes for the first clustering row strictly after `after_time`.
    async fn probe_next(
        &self,
        segment_id: &uuid::Uuid,
        key: &Key,
        after_time: CompactDateTime,
    ) -> Result<Option<DeferredNextTimer>, CassandraDeferStoreError> {
        let result = self
            .session()
            .execute_unpaged(
                &self.queries.probe_next,
                (segment_id, key.as_ref(), after_time),
            )
            .await
            .map_err(CassandraStoreError::from)?;

        let row_opt = result
            .into_rows_result()
            .map_err(CassandraStoreError::from)?
            .maybe_first_row::<ProbedRow>()
            .map_err(CassandraStoreError::from)?;

        Ok(row_opt.and_then(|(time_opt, span_opt, tag)| {
            time_opt.map(|time| DeferredNextTimer {
                time,
                span: span_opt.unwrap_or_default(),
                tag,
            })
        }))
    }

    /// Resolves cache entry; falls back to a static-column DB read on miss.
    async fn resolve_cache_or_read(
        &self,
        key: &Key,
    ) -> Result<(uuid::Uuid, Cached<Option<CachedTimerEntry>>), CassandraDeferStoreError> {
        let segment_id = self.segment_id().await?;
        let read = self.read_next_static(&segment_id, key);
        let cached = self.cache.read(key, read).await?;
        Ok((segment_id, cached))
    }

    /// Converts a `DeferredNextTimer` UDT into a `CachedTimerEntry`.
    fn udt_to_cache_entry(&self, udt: &DeferredNextTimer) -> CachedTimerEntry {
        let context = self.extract_context(&udt.span);
        CachedTimerEntry {
            time: udt.time,
            tag: udt.tag,
            context,
            retry_count: 0,
        }
    }

    /// First-deferral INSERT given pre-resolved partition state. Writes the
    /// clustering row (with span), `next_timer` (preserving any lower live
    /// time), and `retry_count = 0` in a single statement, atomically wiping
    /// any orphan static left by a prior `set_retry_count`. Shared by
    /// `defer_first_timer` and the empty-partition recovery branch of
    /// `append_deferred_timer`.
    async fn defer_first_timer_resolved(
        &self,
        segment_id: &uuid::Uuid,
        trigger: &Trigger,
        cached: &Cached<Option<CachedTimerEntry>>,
    ) -> Result<(), CassandraDeferStoreError> {
        let ttl = self.store.calculate_ttl(trigger.time);
        let span_map = self.inject_span_context(trigger);

        let next_timer = match &cached.value {
            Some(entry) if entry.time < trigger.time => {
                // A lower live time already exists: keep it as next_timer.
                // Reconstruct its span map from the cached context.
                DeferredNextTimer {
                    time: entry.time,
                    span: self.span_map_from_context(&entry.context),
                    tag: entry.tag,
                }
            }
            _ => DeferredNextTimer {
                time: trigger.time,
                span: span_map.clone(),
                tag: Some(trigger.tag),
            },
        };

        let next = cached.then(Some(self.udt_to_cache_entry(&next_timer)), ttl);
        let write = self.session().execute_unpaged(
            &self.queries.insert_deferred_timer_with_retry_count,
            (
                segment_id,
                trigger.key.as_ref(),
                trigger.time,
                &span_map,
                trigger.tag,
                0_i32,
                &next_timer,
                ttl,
            ),
        );
        self.cache
            .write(&trigger.key, next, write)
            .await
            .map_err(CassandraStoreError::from)?;

        Ok(())
    }
}

impl fmt::Debug for CassandraTimerDeferStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CassandraTimerDeferStore")
            .field("segment", &self.segment)
            .finish_non_exhaustive()
    }
}

/// Factory for partition-scoped Cassandra timer defer stores.
///
/// Every store of one provider shares the Cassandra session, the prepared
/// statements, and one write-through cache. Each
/// [`create_store`](TimerDeferStoreProvider::create_store) call gives the
/// new store a new view of the cache.
#[derive(Clone, Debug)]
pub struct CassandraTimerDeferStoreProvider {
    store: CassandraStore,
    queries: Arc<Queries>,
    segment_store: CassandraSegmentStore,
    timer_spans: SpanRelation,
    cache: SharedCache<Option<CachedTimerEntry>>,
}

impl CassandraTimerDeferStoreProvider {
    pub(crate) fn reader(&self) -> DeferredTimers {
        DeferredTimers::new(&self.store, &self.queries)
    }

    /// Creates a provider with shared Cassandra resources and a shared cache
    /// of at most `cache_size` entries.
    #[must_use]
    pub fn new(
        store: CassandraStore,
        queries: Arc<Queries>,
        segment_store: CassandraSegmentStore,
        timer_spans: SpanRelation,
        cache_size: usize,
    ) -> Self {
        Self {
            store,
            queries,
            segment_store,
            timer_spans,
            cache: SharedCache::new(cache_size),
        }
    }
}

impl TimerDeferStoreProvider for CassandraTimerDeferStoreProvider {
    type Store = CassandraTimerDeferStore;

    fn create_store(
        &self,
        topic: Topic,
        partition: Partition,
        consumer_group: &str,
    ) -> Self::Store {
        let segment = LazySegment::new(
            self.segment_store.clone(),
            topic,
            partition,
            Arc::from(consumer_group),
        );
        CassandraTimerDeferStore::new(
            self.store.clone(),
            self.queries.clone(),
            segment,
            self.timer_spans,
            self.cache.assignment(),
        )
    }
}

#[cfg(test)]
pub(crate) mod tests;
