//! Regression: `get_next_deferred_message` must resolve the live tail of a
//! partition even when a dense band of low-offset tombstones sits below it.
//! A forward `LIMIT 1` scan walks the whole graveyard; the store uses a
//! reverse scan so it lands on the live row directly.

use super::*;

/// Density of the tombstone band — chosen to mimic the post-FIFO
/// graveyard observed in production (~5k cells per partition).
const TOMBSTONE_COUNT: i64 = 5_000;

#[tokio::test]
async fn test_get_next_skips_low_offset_tombstones() -> color_eyre::Result<()> {
    let store = build_store().await?;
    let k = key("tombstone-msg");

    // Seed the graveyard as a drained queue leaves it: defer every offset,
    // then complete each one below the live offset. Each completion writes
    // one prefix range tombstone.
    store.defer_first_message(&k, Offset::from(0_i64)).await?;
    for offset in 1..=TOMBSTONE_COUNT {
        store
            .append_deferred_message(&k, Offset::from(offset))
            .await?;
    }
    for offset in 0..TOMBSTONE_COUNT {
        store.complete_through(&k, Offset::from(offset), 0).await?;
    }
    let live_offset = Offset::from(TOMBSTONE_COUNT);
    store.cache.remove(&k);

    // Forward `LIMIT 1` walked the graveyard; reverse `LIMIT 1`
    // resolves on the live tail.
    let got = store.get_next_deferred_message(&k).await?;
    assert_eq!(got, Some((live_offset, 0)));

    store.delete_key(&k).await?;
    Ok(())
}
