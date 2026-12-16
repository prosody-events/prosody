//! Regression: the static read of `get_next_deferred_message` lands on the
//! live tail of a partition. Release 0.10.0 removes each queue entry with a
//! row tombstone, so a drained queue keeps a dense band of them at low
//! offsets. A forward `LIMIT 1` read crosses each one, and Cassandra warns.
//! The store reads in reverse, so it lands on the live row directly.

use super::*;
use crate::cassandra::TABLE_DEFERRED_OFFSETS;

/// More row tombstones than the default `tombstone_warn_threshold` of 1,000,
/// and about the count of one production partition.
const TOMBSTONE_COUNT: i64 = 5_000;

#[tokio::test]
async fn test_get_next_skips_low_offset_tombstones() -> color_eyre::Result<()> {
    let store = build_store().await?;
    let k = key("tombstone-msg");
    let segment_id = store.segment_id().await?;
    let ttl = store.store.base_ttl();
    let live_offset = Offset::from(TOMBSTONE_COUNT);
    store.defer_first_message(&k, live_offset).await?;

    // Seed the graveyard as 0.10.0 drains a queue: one row tombstone for each
    // offset below the live one.
    let remove = store
        .session()
        .prepare(format!(
            "DELETE FROM {TEST_KEYSPACE}.{TABLE_DEFERRED_OFFSETS} WHERE segment_id = ? AND key = \
             ? AND offset = ?"
        ))
        .await?;
    for offset in 0..TOMBSTONE_COUNT {
        let offset = Offset::from(offset);
        store
            .session()
            .execute_unpaged(
                &store.queries.insert_deferred_message_without_retry_count,
                (&segment_id, k.as_ref(), offset, ttl),
            )
            .await?;
        store
            .session()
            .execute_unpaged(&remove, (&segment_id, k.as_ref(), offset))
            .await?;
    }
    store.cache.remove(&k);

    let read = store
        .session()
        .execute_unpaged(&store.queries.get_next_static, (&segment_id, k.as_ref()))
        .await?;
    let warnings: Vec<&str> = read.warnings().collect();
    assert!(warnings.is_empty(), "the head read warned: {warnings:?}");

    let got = store.get_next_deferred_message(&k).await?;
    assert_eq!(got, Some((live_offset, 0)));

    store.delete_key(&k).await?;
    Ok(())
}
