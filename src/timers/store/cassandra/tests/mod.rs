//! Integration tests for [`CassandraTriggerStore`].
//!
//! These tests run against a real Cassandra node and are skipped automatically
//! when one isn't available. They exist because the V3 state-column logic
//! involves conditional write paths (inline vs. overflow vs. absent) and
//! concurrent mutex semantics that are hard to exercise meaningfully with a
//! mock. Running against actual Cassandra also catches serialisation bugs,
//! TTL edge-cases, and UDT schema mismatches that unit tests cannot.
//!
//! [`CassandraTriggerStore`]: super::CassandraTriggerStore

use super::TimerState;
use super::{CassandraTriggerStore, cassandra_store};
use crate::Key;
use crate::cassandra::CassandraStore;
use crate::test_util::TEST_RUNTIME;
use crate::test_util::{integration_test_count, test_cassandra_config};
use crate::timers::TimerType;
use crate::timers::Trigger;
use crate::timers::datetime::CompactDateTime;
use crate::timers::duration::CompactDuration;
use crate::timers::slab::{Slab, SlabId};
use crate::timers::store::operations::TriggerOperations;
use crate::timers::store::{Segment, SegmentId, SegmentVersion, StoredSegment};
use crate::timers::test_support::test_segment;
use crate::tracing::init_test_logging;
use crate::trigger_store_tests;
use color_eyre::Result;
use futures::TryStreamExt;
use futures::pin_mut;
use futures::stream::StreamExt;
use std::collections::HashSet;
use std::ops::RangeInclusive;
use uuid::Uuid;

mod hold;
mod invariant;
mod migration;
mod state;
mod tombstones;

/// Creates a test store and segment, returning `(store, segment_id)`.
async fn setup_test_store(name: &str) -> Result<(CassandraTriggerStore, SegmentId)> {
    setup_test_store_with_version(name, SegmentVersion::V5).await
}

/// Creates a test store and segment with the given version, returning `(store,
/// segment_id)`.
async fn setup_test_store_with_version(
    name: &str,
    version: SegmentVersion,
) -> Result<(CassandraTriggerStore, SegmentId)> {
    let segment = Segment {
        version,
        ..test_segment(name, 60_u32)
    };
    let segment_id = segment.id;
    let config = test_cassandra_config();
    let cassandra_store = CassandraStore::new(&config).await?;
    let store =
        CassandraTriggerStore::with_store(cassandra_store, &config.keyspace, segment.clone())
            .await?;
    store.insert_segment().await?;
    Ok((store, segment_id))
}

// Run the full suite of TriggerStore compliance tests on this implementation.
// Low-level tests use CassandraTriggerStore directly
// High-level tests use TableAdapter<CassandraTriggerStore>
trigger_store_tests!(
    CassandraTriggerStore,
    |slab_size| async move {
        let config = test_cassandra_config();
        let store = CassandraStore::new(&config).await?;
        let segment = test_segment("", slab_size);
        CassandraTriggerStore::with_store(store, &config.keyspace, segment).await
    },
    crate::timers::store::adapter::TableAdapter<CassandraTriggerStore>,
    |slab_size| async move {
        let config = test_cassandra_config();
        let segment = test_segment("", slab_size);
        cassandra_store(&config, segment).await
    },
    integration_test_count(25)
);

/// Acquisition raises a V3 or V4 segment to V5 durably, keeps a V5 or V6
/// segment, and never lowers a version on a repeat acquisition. Acquisition
/// rejects an unknown later version, as a release that does not know V6
/// rejects V6.
#[test]
fn prop_segment_layout_fence() {
    async fn run(slab_size: u16, start: u8) -> Result<bool> {
        use crate::error::{ClassifyError, ErrorCategory};
        let start = SegmentVersion::try_from(3 + (start % 4).cast_signed())?;
        let expected = start.max(SegmentVersion::V5);
        let (store, id) = setup_test_store_with_version("layout-fence", start).await?;
        let slab_size = CompactDuration::new(u32::from(slab_size).max(1));
        let segment = Segment {
            slab_size,
            ..store.segment.clone()
        };
        store
            .update_segment_slab_size(&StoredSegment::from(segment))
            .await?;
        for _ in 0_u8..2 {
            let acquired = store
                .get_segment()
                .await?
                .ok_or_else(|| color_eyre::eyre::eyre!("segment missing"))?;
            assert_eq!(acquired.into_parts().0.version, expected);
            let durable = store
                .get_segment_unchecked(&id)
                .await?
                .ok_or_else(|| color_eyre::eyre::eyre!("segment missing"))?;
            assert_eq!(durable.into_parts().0.version, expected);
        }
        store
            .session()
            .execute_unpaged(&store.queries().update_segment_version, (7_i8, id))
            .await?;
        let error = store
            .get_segment()
            .await
            .err()
            .ok_or_else(|| color_eyre::eyre::eyre!("future layout was accepted"))?;
        assert_eq!(error.classify_error(), ErrorCategory::Terminal);
        store.delete_segment().await?;
        Ok(true)
    }
    fn property(size: u16, start: u8) -> Result<bool> {
        TEST_RUNTIME.block_on(run(size, start))
    }
    quickcheck::QuickCheck::new()
        .tests(integration_test_count(25))
        .quickcheck(property as fn(u16, u8) -> Result<bool>);
}

#[tokio::test]
async fn test_slab_range_wrap_around_edge_cases() -> Result<()> {
    init_test_logging();

    let slab_size = CompactDuration::new(60); // 1 minute slabs
    let (store, _segment_id) =
        setup_test_store_with_version("test_segment", SegmentVersion::V1).await?;

    // Test SlabId values that will cause wrap-around issues
    let boundary = 2_147_483_648u32; // 2^31, becomes negative in i32
    let test_slab_ids = vec![
        boundary - 2,    // 2147483646 -> positive i32
        boundary - 1,    // 2147483647 -> i32::MAX
        boundary,        // 2147483648 -> i32::MIN (negative)
        boundary + 1,    // 2147483649 -> negative i32
        SlabId::MAX - 1, // 4294967294 -> negative i32
        SlabId::MAX,     // 4294967295 -> -1 in i32
    ];

    // Insert test slabs
    for &slab_id in &test_slab_ids {
        let slab = Slab::new(slab_id, slab_size);
        store.insert_slab(slab).await?;
    }

    // Test Case 1: Range that crosses the wrap-around boundary
    let cross_boundary_range = RangeInclusive::new(boundary - 1, boundary + 1);
    let result: HashSet<SlabId> = store
        .get_slab_range(cross_boundary_range)
        .try_collect()
        .await?;

    let expected: HashSet<SlabId> = vec![boundary - 1, boundary, boundary + 1]
        .into_iter()
        .collect();
    assert_eq!(result, expected, "Cross-boundary range failed");

    // Test Case 2: Range entirely in "negative" i32 space (high u32 values)
    let high_range = RangeInclusive::new(boundary, SlabId::MAX);
    let result: HashSet<SlabId> = store.get_slab_range(high_range).try_collect().await?;

    let expected: HashSet<SlabId> = vec![boundary, boundary + 1, SlabId::MAX - 1, SlabId::MAX]
        .into_iter()
        .collect();
    assert_eq!(result, expected, "High range (negative i32) failed");

    // Test Case 3: Range entirely in "positive" i32 space (low u32 values)
    let low_range = RangeInclusive::new(boundary - 2, boundary - 1);
    let result: HashSet<SlabId> = store.get_slab_range(low_range).try_collect().await?;

    let expected: HashSet<SlabId> = vec![boundary - 2, boundary - 1].into_iter().collect();
    assert_eq!(result, expected, "Low range (positive i32) failed");

    // Test Case 4: Single element at boundary
    let single_boundary_range = RangeInclusive::new(boundary, boundary);
    let result: Vec<SlabId> = store
        .get_slab_range(single_boundary_range)
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()?;

    assert_eq!(result, vec![boundary], "Single boundary element failed");

    // Test Case 5: Invalid range (start > end in u32 space)
    let invalid_range = RangeInclusive::new(SlabId::MAX - 1, boundary - 2);
    let result: HashSet<SlabId> = store.get_slab_range(invalid_range).try_collect().await?;

    let expected: HashSet<SlabId> = HashSet::new();
    assert_eq!(result, expected, "Invalid range should return empty set");

    // Cleanup
    store.delete_segment().await?;

    Ok(())
}

#[tokio::test]
async fn test_simple_wrap_around() -> Result<()> {
    init_test_logging();

    let slab_size = CompactDuration::new(60);
    let (store, _segment_id) =
        setup_test_store_with_version("simple_test", SegmentVersion::V1).await?;

    // The critical boundary: 2^31 = 2,147,483,648
    // Values below this are positive i32, values at/above are negative i32
    let boundary = 2_147_483_648u32;
    let test_ids = vec![boundary - 1, boundary, boundary + 1];

    // Insert test slabs
    for &slab_id in &test_ids {
        let slab = Slab::new(slab_id, slab_size);
        store.insert_slab(slab).await?;
    }

    // Test the critical range that crosses the wrap-around boundary
    let wrap_range = RangeInclusive::new(boundary - 1, boundary + 1);
    let mut results = Vec::new();

    let stream = store.get_slab_range(wrap_range);
    pin_mut!(stream);
    while let Some(result) = stream.next().await {
        results.push(result?);
    }

    // Sort results for consistent comparison
    results.sort_unstable();
    let mut expected = test_ids.clone();
    expected.sort_unstable();

    assert_eq!(results, expected, "Wrap-around range query failed");

    // Cleanup
    store.delete_segment().await?;

    Ok(())
}

/// Collects sorted times from `get_key_times`.
async fn collect_key_times(
    store: &CassandraTriggerStore,
    timer_type: TimerType,
    key: &Key,
) -> Result<Vec<CompactDateTime>> {
    let mut times: Vec<CompactDateTime> =
        store.get_key_times(timer_type, key).try_collect().await?;
    times.sort();
    Ok(times)
}

/// Collects sorted times from `get_key_triggers`.
async fn collect_trigger_times(
    store: &CassandraTriggerStore,
    timer_type: TimerType,
    key: &Key,
) -> Result<Vec<CompactDateTime>> {
    let mut times: Vec<CompactDateTime> = store
        .get_key_triggers(timer_type, key)
        .map_ok(|t| t.time)
        .try_collect()
        .await?;
    times.sort();
    Ok(times)
}

/// Collects sorted times for a specific type from
/// `get_key_triggers_all_types`.
async fn collect_all_types_times(
    store: &CassandraTriggerStore,
    timer_type: TimerType,
    key: &Key,
) -> Result<Vec<CompactDateTime>> {
    let mut times: Vec<CompactDateTime> = store
        .get_key_triggers_all_types(key)
        .try_filter_map(|t| async move {
            if t.timer_type == timer_type {
                Ok(Some(t.time))
            } else {
                Ok(None)
            }
        })
        .try_collect()
        .await?;
    times.sort();
    Ok(times)
}

/// Asserts that all three read paths return the expected sorted times for
/// a `(key, timer_type)`.
async fn assert_key_reads(
    store: &CassandraTriggerStore,
    timer_type: TimerType,
    key: &Key,
    expected: &[CompactDateTime],
    phase: &str,
) -> Result<()> {
    assert_eq!(
        collect_key_times(store, timer_type, key).await?,
        expected,
        "{phase}: get_key_times"
    );
    assert_eq!(
        collect_trigger_times(store, timer_type, key).await?,
        expected,
        "{phase}: get_key_triggers"
    );
    assert_eq!(
        collect_all_types_times(store, timer_type, key).await?,
        expected,
        "{phase}: get_key_triggers_all_types"
    );
    Ok(())
}

/// Verifies that two `CassandraTriggerStore` instances sharing a session have
/// independent caches.
///
/// Both stores are scoped to the same segment so that store B can observe
/// data written by store A through the shared Cassandra session.
///
/// 1. Build store A (insert segment, write a trigger) → cache is warm.
/// 2. Build store B with the same segment but a fresh cache → cache is cold.
/// 3. Store B reads the same key via the shared session → returns t1.
/// 4. After the read, store B's cache is now warm.
#[tokio::test]
async fn test_provider_creates_independent_stores() -> Result<()> {
    init_test_logging();

    let segment = test_segment("provider_independent", 60_u32);
    let config = test_cassandra_config();

    // Build store A with the chosen segment.
    let base_a = CassandraStore::new(&config).await?;
    let ops_a =
        CassandraTriggerStore::with_store(base_a, &config.keyspace, segment.clone()).await?;
    ops_a.insert_segment().await?;

    // Build store B with the same segment but a fresh (cold) cache, sharing
    // the same prepared queries.
    let base_b = CassandraStore::new(&config).await?;
    let ops_b =
        CassandraTriggerStore::with_store(base_b, &config.keyspace, segment.clone()).await?;

    let key: Key = format!("provider-test-{}", Uuid::new_v4()).into();
    let tt = TimerType::Application;
    let t1 = CompactDateTime::from(1_000_000u32);

    // Write via store A: clear_and_schedule_key populates store A's cache.
    ops_a
        .clear_and_schedule_key(Trigger::for_testing(key.clone(), t1, tt), &mut Vec::new())
        .await?;

    // Store A cache is warm: Inline(t1).
    let cache_key = (key.clone(), tt);
    let cached_a = ops_a.state_cache.get(&cache_key);
    assert!(cached_a.is_some(), "store A cache should have Inline(t1)");
    let cached_a_state = cached_a.as_ref().map(|h| h.try_lock().map(|g| g.clone()));
    assert!(
        matches!(&cached_a_state, Some(Ok(Some(TimerState::Inline(timer)))) if timer.time == t1),
        "store A cache should have Inline(t1), got {cached_a_state:?}"
    );

    // Store B cache is cold: no entry for this key.
    let cached_b = ops_b.state_cache.get(&cache_key);
    assert!(cached_b.is_none(), "store B cache should be cold (None)");

    // Evict the writer's slot. A query must not fill a replacement slot.
    let (_, slot) = ops_b.take_state(&key, tt).await?;
    ops_b.state_cache.remove(&cache_key);
    let times: Vec<_> = super::query_times(&ops_b, tt, &key).await?;
    assert_eq!(times, [t1]);
    assert!(ops_b.state_cache.get(&cache_key).is_none());
    drop(slot);

    // Store B can still read the data via shared keyspace (same segment ID).
    let times: Vec<CompactDateTime> = ops_b.get_key_times(tt, &key).try_collect().await?;
    assert_eq!(times, vec![t1], "store B should read t1 via shared session");

    // After the read, store B's cache should now be warm (Inline cached from
    // DB).
    let warm_b = ops_b.state_cache.get(&cache_key);
    assert!(warm_b.is_some(), "store B cache should be warm after read");
    let warm_b_state = warm_b.as_ref().map(|h| h.try_lock().map(|g| g.clone()));
    assert!(
        matches!(&warm_b_state, Some(Ok(Some(TimerState::Inline(t)))) if t.time == t1),
        "store B cache should be warm after read, got {warm_b_state:?}"
    );

    // Cleanup.
    ops_a.delete_segment().await?;

    Ok(())
}

/// A warm current-trigger read observes later mutations through the same store.
#[tokio::test]
async fn current_trigger_observes_writer_mutations() -> Result<()> {
    use super::CassandraTriggerStoreProvider;

    use crate::timers::store::{TriggerStore, TriggerStoreProvider};
    init_test_logging();

    let config = test_cassandra_config();
    let base = CassandraStore::new(&config).await?;
    let provider = CassandraTriggerStoreProvider::with_store(base, &config.keyspace).await?;
    let segment = test_segment("writer_handle", 60_u32);
    let writer = provider.create_store(segment);

    let key: Key = format!("writer-{}", Uuid::new_v4()).into();
    let timer_type = TimerType::Application;
    let time = CompactDateTime::from(1_500_000u32);
    let trigger = Trigger::new(key.clone(), time, timer_type, tracing::Span::current());
    let first_tag = trigger.tag;

    writer.add_trigger(trigger).await?;
    assert!(
        writer
            .current_trigger(&key, time, timer_type)
            .await?
            .map(|trigger| trigger.tag)
            == Some(first_tag),
        "current trigger must preserve the first identity"
    );

    writer.remove_trigger(&key, time, timer_type).await?;
    assert!(
        (writer
            .current_trigger(&key, time, timer_type)
            .await?
            .map(|trigger| trigger.tag)
            != Some(first_tag)),
        "removal must invalidate the cached trigger"
    );

    // Reverse flip: a consult that observed (and cached) absence must see a
    // later schedule through the writer.
    let second = Trigger::new(key.clone(), time, timer_type, tracing::Span::current());
    let second_tag = second.tag;
    assert!(
        (writer
            .current_trigger(&key, time, timer_type)
            .await?
            .map(|trigger| trigger.tag)
            != Some(second_tag)),
        "row must remain absent before the next schedule"
    );
    writer.add_trigger(second).await?;
    assert!(
        writer
            .current_trigger(&key, time, timer_type)
            .await?
            .map(|trigger| trigger.tag)
            == Some(second_tag),
        "current trigger must preserve the replacement identity"
    );

    writer.remove_trigger(&key, time, timer_type).await?;
    Ok(())
}
