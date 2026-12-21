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
    DeferredNextTimer, Queries, StoredSuccessor,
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
use scylla::response::query_result::QueryResult;
use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;
use std::time::Instant;
use uuid::Uuid;

pub(crate) mod queries;

mod ops;
mod queue;
mod row;
mod waiting;

pub(super) use waiting::WaitingHint;

/// A clustering row. A static row can have a null original time.
type ProbedRow = (
    Option<CompactDateTime>,
    Option<HashMap<String, String>>,
    Option<i32>,
    Option<StoredSuccessor>,
    Option<i32>,
);

/// The head, retry count, tentative change, their TTLs and the live tail.
type StaticRow = (
    Option<DeferredNextTimer>,
    Option<i32>,
    Option<i32>,
    Option<i32>,
    Option<CompactDateTime>,
    Option<i32>,
    Option<CompactDateTime>,
    Option<(i32, i32)>,
    Option<i32>,
);

/// A queue per segment and key. Each row holds the current tag, its
/// trace context and at most one successor at the original time.
///
/// The static `next_timer` mirrors the earliest live row. Each mutation
/// changes the row and its hint together. The shared retry count and the
/// time of the tentative change are static. An earlier timer can take
/// the head without a change to either value.
#[derive(Clone)]
pub struct CassandraTimerDeferStore {
    assignment: Uuid,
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
            assignment: Uuid::new_v4(),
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

    async fn segment_id(&self) -> Result<Uuid, CassandraDeferStoreError> {
        let segment = self.segment.get().await?;
        Ok(segment.id())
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
    /// the stored tag.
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
        let application = TimerType::Application;
        let trigger = Trigger::with_tag(key.clone(), time, application, entry.tag, span.clone());
        trigger.set_span(span);
        trigger
    }

    /// Read the tail with the static hint. A live tail without a hint
    /// requires repair, even when the retry count also expired.
    async fn read_next_static(
        &self,
        segment_id: &Uuid,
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

        let Some((
            hint,
            count,
            next_ttl,
            retry_ttl,
            pending,
            pending_ttl,
            Some(_),
            waiting,
            retention,
        )) = row_opt
        else {
            return Ok(Cached::lasting(None));
        };
        let count = u32::try_from(count.unwrap_or_default()).unwrap_or_default();
        let waiting = waiting
            .map(|value| WaitingHint::new(value, retention))
            .transpose()?;
        let decode = |row: &DeferredNextTimer| row.entry(self, count, pending, waiting);
        let (entry, ttl) = if let Some(row) = hint {
            (decode(&row)?, next_ttl)
        } else {
            // Old rows have no hint. A later row can outlive the hint.
            let probe = Instant::now();
            let result = self
                .session()
                .execute_unpaged(&self.queries.probe_min, (segment_id, key.as_ref()))
                .await
                .map_err(CassandraStoreError::from)?;
            let Some((row, remaining)) = probed(result)? else {
                return Ok(Cached::lasting(None));
            };
            let entry = decode(&row)?;
            let ttl = self.hint_ttl(&row, remaining, probe);
            if ttl != 1_i32 {
                self.store
                    .execute_unpaged_discard(
                        &self.queries.repair_next_timer,
                        (ttl, &row, segment_id, key.as_ref()),
                    )
                    .await?;
            }
            (entry, Some(ttl))
        };
        Ok(Cached::read(
            Some(entry),
            start,
            [ttl, retry_ttl, pending_ttl, retention],
        ))
    }

    /// Never give a new hint a full retention period for an old row.
    /// Deduct the probe time and one second for rounding. At one second
    /// the caller omits the hint. A later read probes the minimum again.
    fn hint_ttl(&self, row: &DeferredNextTimer, remaining: Option<i32>, probe: Instant) -> i32 {
        let ttl = self.store.calculate_ttl(row.time);
        remaining.map_or(ttl, |seconds| {
            let elapsed = i32::try_from(probe.elapsed().as_secs()).unwrap_or(i32::MAX);
            let limit = seconds.saturating_sub(elapsed).saturating_sub(1).max(1_i32);
            if ttl == 0_i32 { limit } else { ttl.min(limit) }
        })
    }

    /// Resolves cache entry; falls back to a static-column DB read on miss.
    async fn resolve_cache_or_read(
        &self,
        key: &Key,
    ) -> Result<(Uuid, Cached<Option<CachedTimerEntry>>), CassandraDeferStoreError> {
        let segment_id = self.segment_id().await?;
        let read = self.read_next_static(&segment_id, key);
        let cached = self.cache.read(key, read).await?;
        Ok((segment_id, cached))
    }
}

fn probed(
    result: QueryResult,
) -> Result<Option<(DeferredNextTimer, Option<i32>)>, CassandraStoreError> {
    let row = result.into_rows_result()?.maybe_first_row::<ProbedRow>()?;
    Ok(row.and_then(|(time, span, tag, successor, ttl)| {
        time.map(|time| {
            (
                DeferredNextTimer {
                    time,
                    span: span.unwrap_or_default(),
                    tag,
                    successor,
                },
                ttl,
            )
        })
    }))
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
