//! Cassandra-backed message defer store with internal write-through cache.
//!
//! Eliminates tombstone reads by maintaining a `next_offset` static column that
//! always equals the minimum live offset. `get_next` becomes a single
//! static-column read that resolves on the live tail of the partition
//! (`ORDER BY offset DESC LIMIT 1`), skipping the FIFO tombstone graveyard at
//! low `offset`.

use crate::cassandra::CassandraStore;
use crate::cassandra::errors::CassandraStoreError;
use crate::consumer::middleware::defer::cache::{AssignmentCache, Cached, SharedCache};
use crate::consumer::middleware::defer::error::CassandraDeferStoreError;
use crate::consumer::middleware::defer::message::store::cassandra::queries::Queries;
use crate::consumer::middleware::defer::message::store::provider::MessageDeferStoreProvider;
use crate::consumer::middleware::defer::segment::{CassandraSegmentStore, LazySegment};
use crate::{Key, Offset, Partition, Topic};
use scylla::client::session::Session;
use std::fmt;
use std::sync::Arc;
use std::time::Instant;

pub(crate) mod queries;

mod ops;

pub use queries::Queries as MessageQueries;

/// The `get_next_static` row: `next_offset`, `retry_count`, and their TTLs.
type StaticRow = (Option<Offset>, Option<i32>, Option<i32>, Option<i32>);

/// Cassandra-backed message defer store with internal write-through cache.
///
/// # Storage Model
///
/// - **Partition key**: `(segment_id, key)` where segment = `UUIDv5` of
///   `{topic}/{partition}:{consumer_group}`
/// - **Clustering**: `offset ASC` for FIFO ordering
/// - **Static columns**: `next_offset bigint`, `retry_count int` (shared per
///   key)
/// - **TTL**: Fixed duration from [`CassandraStore::base_ttl()`]
///
/// `next_offset` strictly equals the minimum live offset (I1). Every mutating
/// path either keeps it valid or repairs it in the same UNLOGGED BATCH.
#[derive(Clone)]
pub struct CassandraMessageDeferStore {
    store: CassandraStore,
    queries: Arc<Queries>,
    segment: LazySegment<CassandraSegmentStore>,
    /// Write-through cache: `key → Option<(next_offset, retry_count)>`.
    /// `Some(None)` = known-empty; `Some(Some(_))` = live; `None` = unknown.
    cache: AssignmentCache<Option<(Offset, u32)>>,
}

impl CassandraMessageDeferStore {
    /// Creates a store; segment persisted lazily on first access.
    ///
    /// `cache` is the view of this partition assignment into the shared
    /// write-through cache.
    #[must_use]
    pub(crate) fn new(
        store: CassandraStore,
        queries: Arc<Queries>,
        segment: LazySegment<CassandraSegmentStore>,
        cache: AssignmentCache<Option<(Offset, u32)>>,
    ) -> Self {
        Self {
            store,
            queries,
            segment,
            cache,
        }
    }

    fn session(&self) -> &Session {
        self.store.session()
    }

    async fn segment_id(&self) -> Result<uuid::Uuid, CassandraDeferStoreError> {
        let segment = self.segment.get().await?;
        Ok(segment.id())
    }

    /// Reads `(next_offset, retry_count)` static columns from the DB.
    /// Returns `None` if the partition is empty.
    ///
    /// Handles legacy partitions (written before the `next_offset` static
    /// column existed): when `next_offset = NULL` but `retry_count != NULL`,
    /// the partition is ambiguous — it could be post-migration orphan
    /// `retry_count` (empty partition) or pre-migration clustering rows with
    /// no cached hint. A `probe_min` disambiguates, and on a hit we fire a
    /// `repair_next_offset` UPDATE so subsequent reads take the fast path.
    async fn read_next_static(
        &self,
        segment_id: &uuid::Uuid,
        key: &Key,
    ) -> Result<Cached<Option<(Offset, u32)>>, CassandraDeferStoreError> {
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
            Some((Some(offset), retry_opt, next_ttl, retry_ttl)) => {
                let retry_count = retry_opt.and_then(|c| c.try_into().ok()).unwrap_or(0);
                let value = Some((offset, retry_count));
                Ok(Cached::read(value, start, [next_ttl, retry_ttl]))
            }
            Some((None, Some(rc_raw), _, retry_ttl)) => {
                // The repair writes `next_offset` with the base TTL after
                // `start`; `retry_count` keeps its TTL.
                let repaired = self
                    .repair_legacy_partition(segment_id, key, rc_raw)
                    .await?;
                let base_ttl = Some(i32::from(self.store.base_ttl()));
                Ok(Cached::read(repaired, start, [retry_ttl, base_ttl]))
            }
        }
    }

    /// Lazy on-read repair of a legacy partition whose `next_offset` was never
    /// populated. Probes for the minimum live clustering row; on a hit, writes
    /// it back to `next_offset` via an LWW UPDATE and returns the synthesized
    /// entry. On a miss the partition is truly empty (orphan `retry_count`),
    /// and no repair is issued.
    async fn repair_legacy_partition(
        &self,
        segment_id: &uuid::Uuid,
        key: &Key,
        raw_retry_count: i32,
    ) -> Result<Option<(Offset, u32)>, CassandraDeferStoreError> {
        let probe = self
            .session()
            .execute_unpaged(&self.queries.probe_min, (segment_id, key.as_ref()))
            .await
            .map_err(CassandraStoreError::from)?;

        let row_opt = probe
            .into_rows_result()
            .map_err(CassandraStoreError::from)?
            .maybe_first_row::<(Option<Offset>,)>()
            .map_err(CassandraStoreError::from)?;

        let Some((Some(min_offset),)) = row_opt else {
            // No clustering row exists — orphan `retry_count`. `next_offset =
            // NULL` is already the correct state; do not issue a repair.
            return Ok(None);
        };

        let ttl = self.store.base_ttl();
        self.session()
            .execute_unpaged(
                &self.queries.repair_next_offset,
                (ttl, min_offset, segment_id, key.as_ref()),
            )
            .await
            .map_err(CassandraStoreError::from)?;

        let retry_count: u32 = raw_retry_count.try_into().unwrap_or(0);
        Ok(Some((min_offset, retry_count)))
    }

    /// Probes for the first clustering row strictly after `after_offset`.
    /// Returns `None` if no such row exists.
    async fn probe_next(
        &self,
        segment_id: &uuid::Uuid,
        key: &Key,
        after_offset: Offset,
    ) -> Result<Option<Offset>, CassandraDeferStoreError> {
        let result = self
            .session()
            .execute_unpaged(
                &self.queries.probe_next,
                (segment_id, key.as_ref(), after_offset),
            )
            .await
            .map_err(CassandraStoreError::from)?;

        let row_opt = result
            .into_rows_result()
            .map_err(CassandraStoreError::from)?
            .maybe_first_row::<(Option<Offset>,)>()
            .map_err(CassandraStoreError::from)?;

        Ok(row_opt.and_then(|(offset_opt,)| offset_opt))
    }

    /// Resolves `cur_next` from cache; falls back to a static-column DB read on
    /// miss. Returns `(segment_id, cur_next_opt, cur_rc)`.
    async fn resolve_cache_or_read(
        &self,
        key: &Key,
    ) -> Result<(uuid::Uuid, Cached<Option<(Offset, u32)>>), CassandraDeferStoreError> {
        let segment_id = self.segment_id().await?;
        let read = self.read_next_static(&segment_id, key);
        let cached = self.cache.read(key, read).await?;
        Ok((segment_id, cached))
    }

    /// First-deferral INSERT given pre-resolved partition state. Writes the
    /// clustering row, `next_offset = min(offset, cur_next)`, and
    /// `retry_count = 0` in a single statement, atomically wiping any orphan
    /// static left by a prior `set_retry_count`. Shared by
    /// `defer_first_message` and the empty-partition recovery branch of
    /// `append_deferred_message`.
    async fn defer_first_message_resolved(
        &self,
        segment_id: &uuid::Uuid,
        key: &Key,
        offset: Offset,
        cached: &Cached<Option<(Offset, u32)>>,
    ) -> Result<(), CassandraDeferStoreError> {
        let ttl = self.store.base_ttl();
        let new_next = cached
            .value
            .map_or(offset, |(cur_next, _)| cur_next.min(offset));

        let next = cached.then(Some((new_next, 0)), ttl.into());
        let write = self.session().execute_unpaged(
            &self.queries.insert_deferred_message_with_retry_count,
            (segment_id, key.as_ref(), offset, 0_i32, new_next, ttl),
        );
        self.cache
            .write(key, next, write)
            .await
            .map_err(CassandraStoreError::from)?;

        Ok(())
    }
}

impl fmt::Debug for CassandraMessageDeferStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CassandraMessageDeferStore")
            .field("segment", &self.segment)
            .finish_non_exhaustive()
    }
}

/// Factory for partition-scoped Cassandra message defer stores.
///
/// Every store of one provider shares the Cassandra session, the prepared
/// statements, and one write-through cache. Each
/// [`create_store`](MessageDeferStoreProvider::create_store) call gives the
/// new store a new view of the cache.
#[derive(Clone, Debug)]
pub struct CassandraMessageDeferStoreProvider {
    store: CassandraStore,
    queries: Arc<Queries>,
    segment_store: CassandraSegmentStore,
    cache: SharedCache<Option<(Offset, u32)>>,
}

impl CassandraMessageDeferStoreProvider {
    /// Creates a provider with shared Cassandra resources and a shared cache
    /// of at most `cache_size` entries.
    #[must_use]
    pub fn new(
        store: CassandraStore,
        queries: Arc<Queries>,
        segment_store: CassandraSegmentStore,
        cache_size: usize,
    ) -> Self {
        Self {
            store,
            queries,
            segment_store,
            cache: SharedCache::new(cache_size),
        }
    }
}

impl MessageDeferStoreProvider for CassandraMessageDeferStoreProvider {
    type Store = CassandraMessageDeferStore;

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
        CassandraMessageDeferStore::new(
            self.store.clone(),
            self.queries.clone(),
            segment,
            self.cache.assignment(),
        )
    }
}

/// Shared cross-store conformance suite (`defer_store_tests!`) run against a
/// live Cassandra-backed store.
#[cfg(test)]
mod tests;
