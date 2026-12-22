mod expiry;
mod invariant;
mod legacy_repair;
mod overlap;
mod tombstone_reverse_scan;
mod ttl_drift;

use super::*;
use crate::cassandra::{CassandraConfiguration, CassandraStore};
use crate::consumer::middleware::defer::timer::store::{
    MemoryTimerDeferStore, Selected, TimerDeferStore,
};
use crate::test_util::{TEST_KEYSPACE, integration_test_count};
use crate::{ConsumerGroup, Partition, Topic};
use chrono::Utc;
use scylla::value::Unset;
use scylla::{DeserializeValue, SerializeValue};

/// The minimum hint before the successor migration.
#[derive(Debug, DeserializeValue, PartialEq, Eq, SerializeValue)]
struct LegacyHint {
    time: CompactDateTime,
    span: HashMap<String, String>,
    tag: Option<i32>,
}

/// Test helper methods on the store. The test modules use them to read raw
/// Cassandra partition state and to seed legacy fixtures.
impl CassandraTimerDeferStore {
    /// Reads `next_timer` UDT directly from Cassandra for I1/I4 invariant
    /// assertions.
    async fn read_next_timer_for_invariant_check(
        &self,
        key: &Key,
    ) -> color_eyre::Result<Option<(CompactDateTime, HashMap<String, String>)>> {
        let segment_id = self
            .segment_id()
            .await
            .map_err(|e| color_eyre::eyre::eyre!("{e}"))?;
        let result = self
            .session()
            .execute_unpaged(&self.queries.get_next_static, (&segment_id, key.as_ref()))
            .await?;
        let row = result.into_rows_result()?.maybe_first_row::<StaticRow>()?;
        Ok(row.and_then(|(udt_opt, ..)| udt_opt.map(|udt| (udt.time, udt.span))))
    }

    /// Reads the raw partition state for the no-orphan invariant: any
    /// clustering row, the static `next_timer`, and the static
    /// `retry_count`. Returns `(has_clustering, next_timer_set,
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
        let (next_set, rc_set) = match &static_row {
            None => (false, false),
            Some((udt_opt, rc_opt, ..)) => (udt_opt.is_some(), rc_opt.is_some()),
        };

        let has_clustering = static_row.is_some_and(|(_, _, _, _, time, ..)| time.is_some());
        Ok((has_clustering, next_set, rc_set))
    }

    /// Insert a row without a hint. V6 can leave an older hint in place.
    pub(crate) async fn seed_timer(
        &self,
        key: &Key,
        time: CompactDateTime,
        tag: Option<i32>,
        ttl: i32,
    ) -> color_eyre::Result<()> {
        let segment = self.segment_id().await?;
        let span = HashMap::<String, String>::new();
        self.session()
            .execute_unpaged(
                &self.queries.put,
                (
                    segment,
                    key.as_ref(),
                    time,
                    &span,
                    tag,
                    Unset,
                    Unset,
                    Unset,
                    ttl,
                ),
            )
            .await?;
        self.cache.remove(key);
        Ok(())
    }

    /// Seeds a pre-migration legacy partition for tests: inserts clustering
    /// rows without touching `next_timer`, and optionally sets a static
    /// `retry_count`. Invalidates the cache so subsequent reads hit the DB
    /// and exercise the lazy on-read repair path.
    pub(crate) async fn seed_legacy_for_test(
        &self,
        key: &Key,
        clustering_times: &[CompactDateTime],
        retry_count: Option<u32>,
    ) -> color_eyre::Result<()> {
        let segment_id = self
            .segment_id()
            .await
            .map_err(|e| color_eyre::eyre::eyre!("{e}"))?;
        let base_ttl = self.store.base_ttl();

        for &time in clustering_times {
            self.seed_timer(key, time, None, self.store.calculate_ttl(time))
                .await?;
        }

        if let Some(rc) = retry_count {
            let rc_i32: i32 = rc.try_into().unwrap_or(i32::MAX);
            self.session()
                .execute_unpaged(
                    &self.queries.update_retry_count,
                    (base_ttl, rc_i32, &segment_id, key.as_ref()),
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
    Arc::from(format!("{prefix}-{}", Uuid::new_v4()))
}

/// A `CompactDateTime` `offset_secs` in the future, saturating on the
/// `i64`→`u32` epoch conversion rather than wrapping.
fn future_time(offset_secs: u32) -> CompactDateTime {
    let now = u32::try_from(Utc::now().timestamp()).unwrap_or(u32::MAX);
    CompactDateTime::from(now.saturating_add(offset_secs))
}

pub(crate) async fn build_test_store() -> color_eyre::Result<CassandraTimerDeferStore> {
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
        Arc::from(format!("test-consumer-group-{}", Uuid::new_v4())) as ConsumerGroup,
    );
    Ok(CassandraTimerDeferStore::new(
        cassandra_store,
        queries,
        segment,
        SpanRelation::default(),
        SharedCache::new(1_024).assignment(),
    ))
}

crate::timer_defer_store_tests!(
    async { build_test_store().await },
    integration_test_count(25),
    MemoryTimerDeferStore::default()
);

impl Reload for CassandraTimerDeferStore {
    fn evict(&self, key: &Key) {
        self.cache.remove(key);
    }
}

/// End-to-end smoke test of the single-key lifecycle against a live cluster:
/// absent → `defer_first_timer` → `get_next_deferred_timer` → `delete_key` →
/// absent. The shared `timer_defer_store_tests!` suite proves the invariants;
/// this guards the happy path with a readable, concrete assertion.
#[tokio::test]
async fn test_cassandra_timer_defer_store() -> color_eyre::Result<()> {
    let defer_store = build_test_store().await?;

    let key = key("timer-defer-smoke");
    let time = CompactDateTime::from(1000_u32);
    let trigger = Trigger::new(
        key.clone(),
        time,
        TimerType::Application,
        tracing::Span::current(),
    );

    assert!(defer_store.is_deferred(&key).await?.is_none());

    defer_store.defer_first_timer(&trigger).await?;
    assert_eq!(defer_store.is_deferred(&key).await?, Some(0));

    let Selected {
        trigger: retrieved,
        retry_count,
        ..
    } = defer_store
        .get_next_deferred_timer(&key)
        .await?
        .ok_or_else(|| color_eyre::eyre::eyre!("expected timer"))?;
    assert_eq!(retrieved.time, time);
    assert_eq!(retry_count, 0);

    defer_store.delete_key(&key).await?;
    assert!(defer_store.is_deferred(&key).await?.is_none());

    Ok(())
}
