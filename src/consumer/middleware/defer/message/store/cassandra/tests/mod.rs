//! Cassandra-backed [`CassandraMessageDeferStore`] instantiation of the shared
//! [`defer_store_tests!`] model-equivalence suite. Requires a live cluster at
//! `localhost:9042` with the `prosody_test` keyspace.

mod invariant;
mod legacy_repair;
mod tombstone_reverse_scan;

use super::*;
use crate::cassandra::{CassandraConfiguration, CassandraStore};
use crate::consumer::middleware::defer::message::store::{
    MessageDeferStore, MessageRetryCompletionResult,
};
use crate::defer_store_tests;
use crate::test_util::TEST_KEYSPACE;
use crate::{ConsumerGroup, Partition, Topic};

/// Test helper methods on the store. The test modules use them to read raw
/// Cassandra partition state and to seed legacy fixtures.
impl CassandraMessageDeferStore {
    /// Reads `next_offset` directly from Cassandra for I1 invariant assertions.
    async fn read_next_offset_for_invariant_check(
        &self,
        key: &Key,
    ) -> color_eyre::Result<Option<Offset>> {
        let segment_id = self
            .segment_id()
            .await
            .map_err(|e| color_eyre::eyre::eyre!("{e}"))?;
        let result = self
            .session()
            .execute_unpaged(&self.queries.get_next_static, (&segment_id, key.as_ref()))
            .await?;
        let row = result.into_rows_result()?.maybe_first_row::<StaticRow>()?;
        Ok(row.and_then(|(off_opt, ..)| off_opt))
    }

    /// Reads the raw partition state for the no-orphan invariant: any
    /// clustering row, the static `next_offset`, and the static
    /// `retry_count`. Returns `(has_clustering, next_offset_set,
    /// retry_count_set)`.
    async fn read_partition_liveness_for_invariant_check(
        &self,
        key: &Key,
    ) -> color_eyre::Result<(bool, bool, bool)> {
        let segment_id = self
            .segment_id()
            .await
            .map_err(|e| color_eyre::eyre::eyre!("{e}"))?;

        let static_row = self
            .session()
            .execute_unpaged(&self.queries.get_next_static, (&segment_id, key.as_ref()))
            .await?
            .into_rows_result()?
            .maybe_first_row::<StaticRow>()?;
        let (next_set, rc_set) = match static_row {
            None => (false, false),
            Some((off_opt, rc_opt, ..)) => (off_opt.is_some(), rc_opt.is_some()),
        };

        let probe = self
            .session()
            .execute_unpaged(&self.queries.probe_min, (&segment_id, key.as_ref()))
            .await?
            .into_rows_result()?
            .maybe_first_row::<(Option<Offset>,)>()?;
        let has_clustering = matches!(probe, Some((Some(_),)));

        Ok((has_clustering, next_set, rc_set))
    }

    /// Seeds a pre-migration legacy partition for tests: inserts clustering
    /// rows without touching `next_offset`, and optionally sets a static
    /// `retry_count`. Invalidates the cache so subsequent reads hit the DB
    /// and exercise the lazy on-read repair path.
    pub(crate) async fn seed_legacy_for_test(
        &self,
        key: &Key,
        clustering_offsets: &[Offset],
        retry_count: Option<u32>,
    ) -> color_eyre::Result<()> {
        let segment_id = self
            .segment_id()
            .await
            .map_err(|e| color_eyre::eyre::eyre!("{e}"))?;
        let ttl = self.store.base_ttl();

        for &offset in clustering_offsets {
            self.session()
                .execute_unpaged(
                    &self.queries.insert_deferred_message_without_retry_count,
                    (&segment_id, key.as_ref(), offset, ttl),
                )
                .await?;
        }

        if let Some(rc) = retry_count {
            let rc_i32: i32 = rc.try_into().unwrap_or(i32::MAX);
            self.session()
                .execute_unpaged(
                    &self.queries.update_retry_count,
                    (ttl, rc_i32, &segment_id, key.as_ref()),
                )
                .await?;
        }

        self.cache.remove(key);
        Ok(())
    }
}

/// A unique, prefix-tagged key. The prefix tags which test seeded a row in
/// the shared `prosody_test` keyspace; the uuid suffix keeps runs isolated.
fn key(prefix: &str) -> Key {
    Arc::from(format!("{prefix}-{}", uuid::Uuid::new_v4()))
}

pub(super) async fn build_store() -> color_eyre::Result<CassandraMessageDeferStore> {
    let config = CassandraConfiguration::builder()
        .nodes(vec!["localhost:9042".to_owned()])
        .keyspace(TEST_KEYSPACE.to_owned())
        .build()
        .map_err(|e| color_eyre::eyre::eyre!("Config build failed: {e}"))?;
    let cassandra_store = CassandraStore::new(&config).await?;
    let segment_store = CassandraSegmentStore::new(cassandra_store.clone(), TEST_KEYSPACE).await?;
    let queries = Arc::new(Queries::new(cassandra_store.session(), TEST_KEYSPACE).await?);
    let segment = LazySegment::new(
        segment_store,
        Topic::from("test-topic"),
        Partition::from(0_i32),
        Arc::from(format!("test-consumer-group-{}", uuid::Uuid::new_v4())) as ConsumerGroup,
    );
    Ok(CassandraMessageDeferStore::new(
        cassandra_store,
        queries,
        segment,
        SharedCache::new(1_024).assignment(),
    ))
}

defer_store_tests!(async { build_store().await });
