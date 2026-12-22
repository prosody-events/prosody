//! The minimum hint, row and completion stamp change in one partition.
//! A reverse read skips tombstones from earlier deliveries.

use super::TimerConflict;
use crate::cassandra::CassandraStore;
use crate::cassandra::errors::CassandraStoreError;
use crate::consumer::middleware::defer::cache::{AssignmentCache, Cached, SharedCache};
use crate::consumer::middleware::defer::error::CassandraDeferStoreError;
use crate::consumer::middleware::defer::segment::{CassandraSegmentStore, LazySegment};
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
use scylla::response::query_result::QueryResult;
use scylla::value::MaybeUnset;
use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;
use uuid::Uuid;

pub(crate) mod queries;

mod ops;
mod queue;
mod row;
pub(crate) use queries::StoredSuccessor;
pub(super) use queue::Read;
use row::Bound;
use row::Row;

/// A cache miss or a destructive mutation ends the proof that a
/// previously selected row still exists behind an earlier head.
static REVISION: AtomicU64 = AtomicU64::new(1);

fn revision() -> u64 {
    REVISION.fetch_add(1, Ordering::Relaxed)
}

#[derive(Clone, Debug)]
struct CachedTimerEntry {
    head: Row,
    bound: Bound,
    applied: Option<Uuid>,
    retry_count: u32,
    revision: u64,
}

type StoredRow = (DeferredNextTimer, Option<i32>);

/// A clustering row. A static row can have a null original time.
type ProbedRow = (
    Option<CompactDateTime>,
    Option<HashMap<String, String>>,
    Option<i32>,
    Option<StoredSuccessor>,
    Option<i32>,
);

/// Hint, count, tail TTL, count TTL, largest signed time, stage and stamp TTL.
type StaticRow = (
    Option<DeferredNextTimer>,
    Option<i32>,
    Option<i32>,
    Option<i32>,
    Option<CompactDateTime>,
    Option<Uuid>,
    Option<i32>,
);

/// A queue per segment and key. Clones share the assignment cache.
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
    fn new(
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

    fn extract_context(&self, span_map: &HashMap<String, String>) -> Context {
        self.propagator().extract(span_map)
    }

    /// Serializes a cached [`Context`] back into the W3C span-map storage form.
    fn span_map_from_context(&self, context: &Context) -> HashMap<String, String> {
        let mut span_map = HashMap::with_capacity(2);
        self.propagator().inject_context(context, &mut span_map);
        span_map
    }

    /// Each reload starts a dispatch span from the original trace.
    /// The cache holds the context only, so the span can end after dispatch.
    fn reconstruct_trigger(&self, key: &Key, entry: &Row, cached: bool) -> Trigger {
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

    /// A V6 hint can outlive its row. The reverse read confirms a hint
    /// at the tail. Check any other hint at its exact time. Use the
    /// live row's TTL in both cases.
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

        let Some((hint, count, tail_ttl, retry_ttl, Some(last), applied, stamp_ttl)) = row_opt
        else {
            return Ok(Cached::lasting(None));
        };
        let retry_count =
            u32::try_from(count.unwrap_or_default()).map_err(|_| TimerConflict::Invalid)?;
        let bound = Bound::AtMost(i32::from(last));
        let (head, ttl) = match hint {
            Some(row) if row.time == last && row.tag.is_some() => {
                (row.decode(self, start, tail_ttl)?, tail_ttl)
            }
            hint => {
                let mut candidate = match &hint {
                    Some(hint) => self.lookup(*segment_id, key, hint.time).await?,
                    None => None,
                };
                if candidate.is_none() {
                    candidate = self.first(*segment_id, key, None, bound).await?;
                }
                let Some((raw, ttl)) = candidate else {
                    return Ok(Cached::lasting(None));
                };
                let mut row = raw.decode(self, start, ttl)?;
                if row.legacy || hint.as_ref() != Some(&raw) {
                    self.repair(*segment_id, key, raw, row.ttl()?).await?;
                    row.legacy = false;
                }
                (row, ttl)
            }
        };
        Ok(Cached::read(
            Some(CachedTimerEntry {
                head,
                bound,
                applied,
                retry_count,
                revision: revision(),
            }),
            start,
            [ttl, retry_ttl, stamp_ttl],
        ))
    }

    async fn lookup(
        &self,
        segment: Uuid,
        key: &Key,
        time: CompactDateTime,
    ) -> Result<Option<StoredRow>, CassandraDeferStoreError> {
        let result = self
            .session()
            .execute_unpaged(&self.queries.probe_time, (segment, key.as_ref(), time))
            .await
            .map_err(CassandraStoreError::from)?;
        Ok(probed(result)?)
    }

    async fn repair(
        &self,
        segment: Uuid,
        key: &Key,
        mut hint: DeferredNextTimer,
        ttl: i32,
    ) -> Result<(), CassandraDeferStoreError> {
        let tag = MaybeUnset::from_option(hint.tag.is_none().then_some(0_i32));
        // Copy the original trace fields. Propagation can add an empty
        // tracestate.
        hint.tag.get_or_insert_default();
        let time = hint.time;
        self.store
            .execute_unpaged_discard(
                &self.queries.repair_next_timer,
                (ttl, hint, tag, segment, key.as_ref(), time),
            )
            .await?;
        Ok(())
    }

    /// Find the unsigned minimum, optionally after a particular time.
    /// A nonnegative maximum does not rule out rows in the negative half.
    async fn first(
        &self,
        segment: Uuid,
        key: &Key,
        after: Option<CompactDateTime>,
        bound: Bound,
    ) -> Result<Option<StoredRow>, CassandraDeferStoreError> {
        let Bound::AtMost(last) = bound else {
            return Ok(None);
        };
        let q = &self.queries;
        let key = key.as_ref();
        let result = match after {
            Some(time) if i32::from(time) == last => None,
            Some(time) => {
                let query = if i32::from(time) < 0_i32 {
                    &q.probe_next_negative
                } else {
                    &q.probe_next
                };
                probed(
                    self.session()
                        .execute_unpaged(query, (segment, key, time))
                        .await
                        .map_err(CassandraStoreError::from)?,
                )?
            }
            None if last < 0_i32 => None,
            None => probed(
                self.session()
                    .execute_unpaged(&q.probe_min, (segment, key))
                    .await
                    .map_err(CassandraStoreError::from)?,
            )?,
        };
        let row = if result.is_none() && after.is_none_or(|time| i32::from(time) >= 0_i32) {
            probed(
                self.session()
                    .execute_unpaged(&q.probe_negative, (segment, key))
                    .await
                    .map_err(CassandraStoreError::from)?,
            )?
        } else {
            result
        };
        Ok(row)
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

fn probed(result: QueryResult) -> Result<Option<StoredRow>, CassandraStoreError> {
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
