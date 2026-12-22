use super::*;

/// Density of the tombstone band — chosen to mimic the post-FIFO
/// graveyard observed in production (~5k cells per partition).
const TOMBSTONE_COUNT: u32 = 5_000;

#[tokio::test]
async fn test_get_next_skips_low_time_tombstones() -> color_eyre::Result<()> {
    let store = build_test_store().await?;
    let k = key("tombstone-timer");
    let segment_id = store
        .segment_id()
        .await
        .map_err(|e| color_eyre::eyre::eyre!("{e}"))?;
    let empty_span: HashMap<String, String> = HashMap::new();

    // Anchor the graveyard high enough in the future that each
    // clustering row's TTL is large; the live tail sits above the
    // band so its `original_time` strictly orders after the
    // tombstones.
    let base = future_time(3_600);

    for i in 0..TOMBSTONE_COUNT {
        let t = CompactDateTime::from(base.epoch_seconds().saturating_add(i));
        let ttl = store.store.calculate_ttl(t);
        store
            .session()
            .execute_unpaged(
                &store.queries.put,
                (
                    &segment_id,
                    k.as_ref(),
                    t,
                    &empty_span,
                    None::<i32>,
                    Unset,
                    Unset,
                    Unset,
                    ttl,
                ),
            )
            .await?;
        store
            .session()
            .execute_unpaged(
                &store.queries.remove_deferred_timer,
                (&segment_id, k.as_ref(), t),
            )
            .await?;
    }

    // Live row + `next_timer` above the tombstone band.
    let live_time = CompactDateTime::from(base.epoch_seconds().saturating_add(TOMBSTONE_COUNT));
    let live_ttl = store.store.calculate_ttl(live_time);
    let next_udt = DeferredNextTimer {
        time: live_time,
        span: empty_span.clone(),
        tag: None,
        successor: None,
    };
    store
        .session()
        .execute_unpaged(
            &store.queries.put,
            (
                &segment_id,
                k.as_ref(),
                live_time,
                &empty_span,
                None::<i32>,
                Unset,
                0_i32,
                &next_udt,
                live_ttl,
            ),
        )
        .await?;
    store.cache.remove(&k);

    // Forward `LIMIT 1` walked the graveyard; reverse `LIMIT 1`
    // resolves on the live tail.
    let got = store.get_next_deferred_timer(&k).await?;
    let Selected {
        trigger,
        retry_count: rc,
        ..
    } = got.ok_or_else(|| color_eyre::eyre::eyre!("expected timer"))?;
    assert_eq!(trigger.time, live_time);
    assert_eq!(rc, 0);

    store.delete_key(&k).await?;
    Ok(())
}
