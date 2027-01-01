//! Cassandra-backed [`TriggerStore`] implementation.
//!
//! The V3 schema eliminates range tombstones by maintaining a `state` static
//! map column alongside the clustering rows. Every `(key, timer_type)` pair
//! carries a [`TimerState`] — [`Absent`], [`Inline`], or [`Overflow`] — that
//! lets the common single-timer case skip clustering row I/O entirely and
//! allows `clear_and_schedule_key` to issue a plain `UPDATE` instead of a
//! `DELETE`-bearing `BATCH`.
//!
//! This file is the public hub: it defines [`CassandraTriggerStore`], its
//! constructors, and the shared low-level helpers (`execute_unpaged_discard`,
//! for example) that all submodules call. The bulk of the logic lives in
//! focused submodules to keep individual files navigable.
//!
//! [`TriggerStore`]: crate::timers::store::TriggerStore
//! [`Absent`]: crate::timers::store::cassandra::TimerState::Absent
//! [`Inline`]: crate::timers::store::cassandra::TimerState::Inline
//! [`Overflow`]: crate::timers::store::cassandra::TimerState::Overflow
//! [`CassandraTriggerStore`]: crate::timers::store::cassandra::CassandraTriggerStore
//! [`TimerState`]: crate::timers::store::cassandra::TimerState

use crate::cassandra::CassandraStore;
use crate::cassandra::errors::CassandraStoreError;
use crate::timers::datetime::CompactDateTime;
use crate::timers::duration::CompactDuration;
use crate::timers::slab::SlabId;
use crate::timers::store::cassandra::queries::Queries;
use crate::timers::store::cassandra::trigger_store::anchor_after_watermark;
use crate::timers::store::{Segment, SegmentId, SegmentVersion, StoredSegment};
use educe::Educe;
use opentelemetry::propagation::TextMapCompositePropagator;
use quick_cache::sync::Cache;
use scylla::client::session::Session;
use scylla::serialize::row::SerializeRow;
use scylla::statement::prepared::PreparedStatement;
use state::{CachedState, StateCacheKey};
use std::sync::Arc;
use tracing::instrument;
#[cfg(test)]
use {
    scylla::errors::ExecutionError,
    std::sync::atomic::{AtomicBool, Ordering},
    std::time::Duration,
};

mod error;
mod mutators;
mod provider;
mod state;
mod trigger_store;
pub(crate) use trigger_store::query_times;

mod queries;

#[cfg(test)]
mod tests;

/// V1 schema operations (internal, Cassandra-only).
pub(crate) mod v1;

/// Migration utilities for V1→V2 and slab size changes (internal,
/// Cassandra-only).
pub(crate) mod migration;

pub use crate::cassandra::CassandraConfiguration;
pub use error::CassandraTriggerStoreError;
pub use provider::{CassandraTriggerStoreProvider, cassandra_store};
pub use state::{InlineTimer, TimerState};

/// Cassandra-based implementation of [`TriggerStore`](super::TriggerStore).
///
/// Each store serves one partition. Its clones share the timer-state cache.
/// [`CassandraTriggerStoreProvider`] creates the store.
#[derive(Clone, Educe)]
#[educe(Debug)]
pub struct CassandraTriggerStore {
    pub(super) store: CassandraStore,
    pub(super) queries: Arc<Queries>,
    pub(super) segment: Segment,
    /// Per-partition cache of `(Key, TimerType) → TimerState`.
    ///
    /// Tracks the current state of each key/type pair:
    /// - `Inline(timer)` — exactly 1 timer, stored in the state column
    /// - `Overflow` — >1 timers, stored in clustering rows
    /// - `Absent` — 0 timers (post-V3: all states including Absent are cached)
    ///
    /// Cache miss → `take_state` reads only the requested type via
    /// `fetch_state` (single map-entry query).
    #[educe(Debug(ignore))]
    pub(super) state_cache: Arc<Cache<StateCacheKey, CachedState>>,
    /// Makes the next write fail after Cassandra applied it.
    #[cfg(test)]
    pub(super) lose_reply: Arc<AtomicBool>,
}

#[expect(
    clippy::multiple_inherent_impl,
    reason = "impl blocks are split across submodules (mutators.rs, trigger_store.rs) for \
              file-size management; each file implements a distinct concern"
)]
impl CassandraTriggerStore {
    /// Creates a new Cassandra trigger store using an existing
    /// `CassandraStore`.
    ///
    /// This allows sharing a single Cassandra session across multiple stores
    /// (e.g., trigger store and defer store), avoiding the creation of multiple
    /// sessions which is not allowed.
    ///
    /// # Errors
    ///
    /// Returns error if query preparation fails.
    pub async fn with_store(
        store: CassandraStore,
        keyspace: &str,
        segment: Segment,
    ) -> Result<Self, CassandraTriggerStoreError> {
        let queries = Arc::new(Queries::new(store.session(), keyspace).await?);

        Ok(Self::with_shared(store, queries, segment))
    }

    /// Creates a store using pre-existing shared resources and a fresh cache.
    ///
    /// Used by `CassandraTriggerStoreProvider` to create per-partition stores
    /// that share the session and queries but have independent caches.
    pub(super) fn with_shared(
        store: CassandraStore,
        queries: Arc<Queries>,
        segment: Segment,
    ) -> Self {
        Self {
            store,
            queries,
            segment,
            state_cache: state::new_state_cache(),
            #[cfg(test)]
            lose_reply: Arc::default(),
        }
    }

    pub(super) fn session(&self) -> &Session {
        self.store.session()
    }

    pub(super) fn queries(&self) -> &Queries {
        &self.queries
    }

    pub(super) fn propagator(&self) -> &TextMapCompositePropagator {
        self.store.propagator()
    }

    pub(super) fn calculate_ttl(&self, time: CompactDateTime) -> i32 {
        self.store.calculate_ttl(time)
    }

    /// Executes an unpaged query and discards the result, delegating to
    /// [`CassandraStore::execute_unpaged_discard`].
    pub(super) async fn execute_unpaged_discard(
        &self,
        query: &PreparedStatement,
        params: impl SerializeRow,
    ) -> Result<(), CassandraTriggerStoreError> {
        self.store.execute_unpaged_discard(query, params).await?;
        #[cfg(test)]
        if self.lose_reply.swap(false, Ordering::Relaxed) {
            let lost = ExecutionError::RequestTimeout(Duration::ZERO);
            return Err(CassandraStoreError::from(lost).into());
        }
        Ok(())
    }

    /// Creates V1 operations on-demand for migration support.
    ///
    /// This method constructs a `V1Operations` instance that provides access
    /// to V1 schema operations (reading/writing data without `timer_type`).
    /// Only used during V1→V2 migration.
    pub(crate) fn v1(&self) -> v1::V1Operations {
        v1::V1Operations::new(self.store.clone(), Arc::clone(&self.queries))
    }

    /// Writes the slab size and slab watermark of `segment` in one batch:
    /// the commit point of a slab-size migration. The watermark gets the same
    /// TTL as the other watermark writes.
    #[instrument(level = "debug", skip(self), err(level = "warn"))]
    async fn update_segment_slab_size(
        &self,
        segment: &StoredSegment,
    ) -> Result<(), CassandraTriggerStoreError> {
        let slab_size = segment.segment.slab_size;
        let ttl = self.calculate_ttl(anchor_after_watermark(segment.slab_watermark, slab_size));
        let watermark = segment
            .slab_watermark
            .map(|w| i32::from_le_bytes(w.to_le_bytes()));
        self.execute_unpaged_discard(
            &self.queries().update_segment_slab_size,
            (slab_size, self.segment.id, ttl, watermark, self.segment.id),
        )
        .await
    }

    /// Reads a segment from the database without applying any migrations.
    ///
    /// This is an internal helper used during migration to reload segments
    /// after version or slab size updates, avoiding infinite recursion.
    pub(super) async fn get_segment_unchecked(
        &self,
        segment_id: &SegmentId,
    ) -> Result<Option<StoredSegment>, CassandraTriggerStoreError> {
        let row = self
            .session()
            .execute_unpaged(&self.queries().get_segment, (segment_id,))
            .await
            .map_err(CassandraStoreError::from)?
            .into_rows_result()
            .map_err(CassandraStoreError::from)?
            .maybe_first_row::<(String, CompactDuration, Option<SegmentVersion>, Option<i32>)>()
            .map_err(CassandraStoreError::from)?;

        let Some((name, slab_size, version, slab_watermark)) = row else {
            return Ok(None);
        };

        let segment = Segment {
            id: *segment_id,
            name,
            slab_size,
            version: version.unwrap_or(SegmentVersion::V1),
        };
        let slab_watermark = slab_watermark.map(|w| SlabId::from_le_bytes(w.to_le_bytes()));
        Ok(Some(StoredSegment::new(segment, slab_watermark)))
    }
}
