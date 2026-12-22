use super::*;
use crate::cassandra::TABLE_DEFERRED_TIMERS;
use crate::consumer::middleware::defer::timer::store::Next;
use crate::timers::duration::CompactDuration;
use color_eyre::eyre::eyre;

/// Tolerance for the gap between our local clock reading of `target` and
/// the wall-clock the cluster used when it bound the TTL: request latency
/// plus any skew between the test box and the Cassandra node. Generous on
/// purpose — every test below uses a multi-hour lead, so the assertion
/// still rejects a `base_ttl()` regression with room to spare.
const CLOCK_SKEW_SECS: i32 = 60;

fn trigger(key: &Key, time: CompactDateTime) -> Trigger {
    Trigger::new(
        key.clone(),
        time,
        TimerType::Application,
        tracing::Span::current(),
    )
}

/// Seeds a two-row FIFO partition: a `low` timer at the head followed by a
/// `high` successor. Every drift case starts here, then removes the head
/// and asserts the surviving `next_timer` re-anchors on `high`.
async fn seed_low_then_high(
    store: &CassandraTimerDeferStore,
    k: &Key,
    low: CompactDateTime,
    high: CompactDateTime,
) -> color_eyre::Result<i32> {
    let first = trigger(k, low);
    store.defer_first_timer(&first).await?;
    store.append_deferred_timer(&trigger(k, high)).await?;
    Ok(first.tag)
}

/// Reads `TTL(next_timer)` directly from Cassandra. `Ok(None)` means the
/// column is unset (NULL); a present TTL is returned in seconds.
async fn read_next_timer_ttl(
    store: &CassandraTimerDeferStore,
    key: &Key,
) -> color_eyre::Result<Option<i32>> {
    let segment_id = store.segment_id().await.map_err(|e| eyre!("{e}"))?;
    let cql = format!(
        "SELECT TTL(next_timer) FROM prosody_test.{TABLE_DEFERRED_TIMERS} WHERE segment_id = ? \
         AND key = ?"
    );
    let row = store
        .session()
        .query_unpaged(cql, (segment_id, key.as_ref()))
        .await?
        .into_rows_result()?
        .maybe_first_row::<(Option<i32>,)>()?;
    Ok(row.and_then(|(ttl_opt,)| ttl_opt))
}

/// Asserts `next_timer`'s TTL is anchored on the natural end time of the
/// row it now points at — `calculate_ttl(target)`, which adds `base_ttl()`
/// (the grace period) to the lead time of `target` — rather than on
/// `base_ttl()` alone. The drift bug surfaces as `ttl == base_ttl`; the fix
/// lifts the TTL by the referenced row's lead time.
async fn assert_next_timer_ttl_anchored(
    store: &CassandraTimerDeferStore,
    k: &Key,
    target: CompactDateTime,
    site: &str,
) -> color_eyre::Result<()> {
    let ttl = read_next_timer_ttl(store, k)
        .await?
        .ok_or_else(|| eyre!("{site}: expected TTL on next_timer"))?;
    let base_ttl_secs: i32 = store.store.base_ttl().seconds().try_into()?;
    let expected = store.store.calculate_ttl(target);

    assert!(
        ttl >= expected - CLOCK_SKEW_SECS,
        "{site}: TTL drift — expected ≈ {expected} (calculate_ttl), got {ttl} (base_ttl = \
         {base_ttl_secs})"
    );
    assert!(
        ttl > base_ttl_secs,
        "{site}: TTL still equals base_ttl ({base_ttl_secs}); fix did not take effect: ttl = {ttl}"
    );
    Ok(())
}

#[tokio::test]
async fn test_complete_retry_success_fifo_ttl_matches_successor() -> color_eyre::Result<()> {
    let store = build_test_store().await?;
    let k = key("ttl-drift-complete");
    let low = future_time(30);
    let high = future_time(7200);
    let tag = seed_low_then_high(&store, &k, low, high).await?;

    let plan = store.recover(&k, low, tag, None, None).await?;
    store.finish(plan).await?;

    assert_next_timer_ttl_anchored(&store, &k, high, "complete_retry_success").await
}

#[tokio::test]
async fn test_remove_deferred_timer_min_ttl_matches_successor() -> color_eyre::Result<()> {
    let store = build_test_store().await?;
    let k = key("ttl-drift-remove");
    let low = future_time(30);
    let high = future_time(7200);
    seed_low_then_high(&store, &k, low, high).await?;

    store.remove_deferred_timer(&k, low).await?;

    assert_next_timer_ttl_anchored(&store, &k, high, "remove_deferred_timer").await
}

#[tokio::test]
async fn test_legacy_repair_ttl_matches_min_clustering_row() -> color_eyre::Result<()> {
    let store = build_test_store().await?;
    let k = key("ttl-drift-legacy");
    let t = future_time(7200);
    store.seed_legacy_for_test(&k, &[t], Some(0)).await?;

    // First read fires the lazy on-read repair UPDATE on next_timer.
    let got = store.get_next_deferred_timer(&k).await?;
    assert!(got.is_some());

    assert_next_timer_ttl_anchored(&store, &k, t, "repair_legacy_partition").await
}

/// The queue can advance to an old row or repair the same row after its
/// hint expires. Neither path can give the hint a fresh retention period.
#[tokio::test]
async fn a_rebuilt_hint_keeps_the_expiry_of_the_waiting_row() -> color_eyre::Result<()> {
    let store = build_test_store().await?;
    let key = key("waiting-expiry");
    let segment = store.segment_id().await?;
    let low = CompactDateTime::from(10_u32);
    let time = CompactDateTime::from(11_u32);
    let high = CompactDateTime::from(12_u32);
    store.defer_first_timer(&trigger(&key, low)).await?;
    store.append_deferred_timer(&trigger(&key, high)).await?;

    let span = HashMap::<String, String>::new();
    let saved = StoredSuccessor {
        tag: 32,
        span: span.clone(),
    };
    let ttl = 180_i32;
    store
        .session()
        .execute_unpaged(
            &store.queries.put,
            (
                segment,
                key.as_ref(),
                time,
                &span,
                31_i32,
                &saved,
                Unset,
                Unset,
                ttl,
            ),
        )
        .await?;
    store.evict(&key);
    store.remove_deferred_timer(&key, low).await?;

    for repair in [false, true] {
        if repair {
            store
                .session()
                .query_unpaged(
                    format!(
                        "DELETE next_timer, retry_count FROM prosody_test.{TABLE_DEFERRED_TIMERS} \
                         WHERE segment_id = ? AND key = ?"
                    ),
                    (segment, key.as_ref()),
                )
                .await?;
        }
        store.evict(&key);
        let selected = store
            .get_next_deferred_timer(&key)
            .await?
            .ok_or_else(|| eyre!("the live waiting timer disappeared"))?;
        assert!(
            selected.covers(CompactDuration::new(60)),
            "the store rejected a covered recovery window"
        );
        assert!(
            !selected.covers(CompactDuration::new(180)),
            "the store accepted a short recovery window"
        );
        let Selected {
            trigger: head,
            next,
            ..
        } = selected;
        assert_eq!(
            (head.time, head.tag),
            (time, 31_i32),
            "the hint changed the delivery"
        );
        assert_eq!(
            next.map(|saved| saved.tag),
            Some(32_i32),
            "the hint lost the successor"
        );
        let remaining = read_next_timer_ttl(&store, &key).await?;
        assert!(
            matches!(remaining, Some(seconds) if seconds > 0_i32 && seconds <= ttl),
            "the hint outlived its waiting row after repair={repair}, ttl={remaining:?}"
        );
    }
    let plan = store.recover(&key, time, 31, None, None).await?;
    store.finish(plan).await?;
    store.delete_key(&key).await?;
    Ok(())
}

/// A delayed commit can leave only a fraction of the original retry lifetime.
#[tokio::test]
async fn a_delayed_successor_expires_before_its_wakeup() -> color_eyre::Result<()> {
    let store = build_test_store().await?;
    let key = key("delayed-successor");
    let first = trigger(&key, 10_u32.into());
    store.defer_first_timer(&first).await?;
    let selected = store
        .get_next_deferred_timer(&key)
        .await?
        .ok_or_else(|| eyre!("missing first delivery"))?;
    let next = Next {
        tag: first.tag.wrapping_add(1),
        context: first.context(),
    };
    let change = store.prepare(&selected, Some(next), None).await?;
    let deadline = CompactDateTime::now()?.add_duration(CompactDuration::new(180))?;
    store.finish(change.covered_by(deadline)).await?;

    let segment = store.segment_id().await?;
    let (ttl, hint) = store
        .session()
        .query_unpaged(
            format!(
                "SELECT TTL(tag), TTL(next_timer) FROM {TEST_KEYSPACE}.{TABLE_DEFERRED_TIMERS} \
                 WHERE segment_id = ? AND key = ? AND original_time = ?"
            ),
            (segment, key.as_ref(), first.time),
        )
        .await?
        .into_rows_result()?
        .single_row::<(Option<i32>, Option<i32>)>()?;
    assert_eq!(ttl, hint, "the row and its hint have different lifetimes");
    assert!(
        ttl.is_some_and(|seconds| (1_i32..=180_i32).contains(&seconds)),
        "the successor outlived its retry"
    );

    store.evict(&key);
    let selected = store
        .get_next_deferred_timer(&key)
        .await?
        .ok_or_else(|| eyre!("missing successor after reassignment"))?;
    assert_eq!(selected.trigger.tag, first.tag.wrapping_add(1));
    assert!(selected.remaining() <= deadline.compact_duration_from_now()?);
    let stage = (Uuid::new_v4(), CompactDuration::new(180));
    let drain = store.prepare(&selected, None, Some(stage)).await?;
    assert!(drain.drains());
    store.finish(drain).await?;
    assert!(store.get_next_deferred_timer(&key).await?.is_none());
    Ok(())
}
