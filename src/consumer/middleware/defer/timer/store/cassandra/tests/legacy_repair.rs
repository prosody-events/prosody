use super::*;
use crate::cassandra::TABLE_DEFERRED_TIMERS;
use crate::consumer::middleware::defer::timer::store::{Next, Successor, Window};
use crate::test_util::sampled_remote_context;
use crate::timers::duration::CompactDuration;
use color_eyre::eyre::eyre;
use opentelemetry::trace::TraceContextExt;
use scylla::{DeserializeValue, SerializeValue};
use uuid::Uuid;

/// The minimum hint before the successor migration.
#[derive(Debug, DeserializeValue, PartialEq, Eq, SerializeValue)]
struct LegacyHint {
    time: CompactDateTime,
    span: HashMap<String, String>,
    tag: Option<i32>,
}

/// Asserts the persisted static `next_timer` anchor for `k` has the
/// expected time (or is absent). `None` handles the unrepaired/empty case.
async fn assert_next_timer(
    store: &CassandraTimerDeferStore,
    k: &Key,
    expected: Option<CompactDateTime>,
) -> color_eyre::Result<()> {
    let db_next = store.read_next_timer_for_invariant_check(k).await?;
    assert_eq!(db_next.map(|(time, _)| time), expected);
    Ok(())
}

#[tokio::test]
async fn test_legacy_get_next_repairs() -> color_eyre::Result<()> {
    let store = build_test_store().await?;
    let k = key("legacy-timer");
    let t = future_time(60);
    store.seed_legacy_for_test(&k, &[t], Some(2)).await?;

    let got = store.get_next_deferred_timer(&k).await?;
    let (trigger, rc, successor) = got.ok_or_else(|| eyre!("expected timer"))?;
    assert_eq!(trigger.time, t);
    assert_eq!(rc, 2);
    assert!(matches!(successor, Successor::Empty));
    // A row without a stored tag reads as tag 0 from the row, from the
    // repaired static column, and from the cache.
    assert_eq!(trigger.tag, 0_i32, "the row without a tag read another tag");

    assert_next_timer(&store, &k, Some(t)).await?;
    for invalidate in [false, true] {
        if invalidate {
            store.cache.remove(&k);
        }
        let got = store.get_next_deferred_timer(&k).await?;
        let (trigger, ..) = got.ok_or_else(|| eyre!("expected timer"))?;
        assert_eq!(
            trigger.tag, 0_i32,
            "the row without a tag read another tag, invalidate {invalidate}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn test_legacy_is_deferred_repairs() -> color_eyre::Result<()> {
    let store = build_test_store().await?;
    let k = key("legacy-timer");
    let t = future_time(90);
    store.seed_legacy_for_test(&k, &[t], Some(1)).await?;

    let rc = store.is_deferred(&k).await?;
    assert_eq!(rc, Some(1_u32));

    assert_next_timer(&store, &k, Some(t)).await?;
    Ok(())
}

#[tokio::test]
async fn test_legacy_defer_first_on_legacy_partition() -> color_eyre::Result<()> {
    let store = build_test_store().await?;
    let k = key("legacy-timer");
    let low = future_time(30);
    let high = future_time(120);
    store.seed_legacy_for_test(&k, &[low], Some(3)).await?;

    let trigger = Trigger::new(
        k.clone(),
        high,
        TimerType::Application,
        tracing::Span::current(),
    );
    store.defer_first_timer(&trigger).await?;

    assert_next_timer(&store, &k, Some(low)).await?;
    Ok(())
}

#[tokio::test]
async fn test_legacy_append_on_legacy_partition() -> color_eyre::Result<()> {
    let store = build_test_store().await?;
    let k = key("legacy-timer");
    let seeded = future_time(120);
    let earlier = future_time(10);
    store.seed_legacy_for_test(&k, &[seeded], Some(0)).await?;

    let trigger = Trigger::new(
        k.clone(),
        earlier,
        TimerType::Application,
        tracing::Span::current(),
    );
    store.append_deferred_timer(&trigger).await?;

    assert_next_timer(&store, &k, Some(earlier)).await?;
    Ok(())
}

#[tokio::test]
async fn test_legacy_complete_retry_at_min() -> color_eyre::Result<()> {
    let store = build_test_store().await?;
    let k = key("legacy-timer");
    let low = future_time(30);
    let high = future_time(90);
    store
        .seed_legacy_for_test(&k, &[low, high], Some(2))
        .await?;

    let result = store.complete_retry_success(&k, low, 0).await?;
    assert_eq!(result, TimerRetryCompletionResult::MoreTimers);

    assert_next_timer(&store, &k, Some(high)).await?;
    Ok(())
}

#[tokio::test]
async fn test_legacy_complete_retry_above_min() -> color_eyre::Result<()> {
    let store = build_test_store().await?;
    let k = key("legacy-timer");
    let low = future_time(30);
    let high = future_time(90);
    store
        .seed_legacy_for_test(&k, &[low, high], Some(2))
        .await?;

    let result = store.complete_retry_success(&k, high, 0).await?;
    assert_eq!(result, TimerRetryCompletionResult::MoreTimers);

    assert_next_timer(&store, &k, Some(low)).await?;
    Ok(())
}

#[tokio::test]
async fn test_legacy_orphan_retry_count_only() -> color_eyre::Result<()> {
    let store = build_test_store().await?;
    let k = key("legacy-timer");
    store.seed_legacy_for_test(&k, &[], Some(4)).await?;

    let got = store.get_next_deferred_timer(&k).await?;
    assert!(got.is_none());

    assert_next_timer(&store, &k, None).await?;
    Ok(())
}

#[tokio::test]
async fn test_legacy_timer_span_preserved_on_repair() -> color_eyre::Result<()> {
    let store = build_test_store().await?;
    let k = key("legacy-timer");
    let t = future_time(45);

    // Seed a clustering row without either static hint.
    let span_map = {
        let mut m: HashMap<String, String> = HashMap::new();
        m.insert(
            "traceparent".to_owned(),
            "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01".to_owned(),
        );
        m
    };
    let segment_id = store.segment_id().await.map_err(|e| eyre!("{e}"))?;
    let ttl = store.store.calculate_ttl(t);
    // Seed clustering row with the distinct span.
    store
        .session()
        .execute_unpaged(
            &store.queries.put,
            (
                &segment_id,
                k.as_ref(),
                t,
                &span_map,
                None::<i32>,
                Unset,
                Unset,
                Unset,
                Unset,
                ttl,
            ),
        )
        .await?;
    store.cache.remove(&k);

    let got = store.get_next_deferred_timer(&k).await?;
    let (trigger, count, successor) = got.ok_or_else(|| eyre!("expected timer"))?;
    assert_eq!((trigger.time, trigger.tag, count), (t, 0_i32, 0_u32));
    assert!(matches!(successor, Successor::Empty));

    // The repaired next_timer UDT carries the seeded span map verbatim.
    let db_next = store.read_next_timer_for_invariant_check(&k).await?;
    let (db_time, db_span) = db_next.ok_or_else(|| eyre!("no next_timer"))?;
    assert_eq!(db_time, t);
    assert_eq!(db_span, span_map);
    Ok(())
}

#[tokio::test]
async fn test_legacy_repair_idempotent() -> color_eyre::Result<()> {
    let store = build_test_store().await?;
    let k = key("legacy-timer");
    let t = future_time(60);
    store.seed_legacy_for_test(&k, &[t], Some(5)).await?;

    let first = store.get_next_deferred_timer(&k).await?;
    assert!(first.is_some());

    // Cache populated; second call served from cache, no re-probe.
    let cached = store.cache.get(&k).map(|cached| cached.value);
    assert!(matches!(cached, Some(Some(entry)) if entry.time == t && entry.retry_count == 5));

    let second = store.get_next_deferred_timer(&k).await?;
    let (trigger, rc, _) = second.ok_or_else(|| eyre!("expected timer"))?;
    assert_eq!(trigger.time, t);
    assert_eq!(rc, 5);
    Ok(())
}

#[tokio::test]
async fn test_legacy_remove_at_min() -> color_eyre::Result<()> {
    let store = build_test_store().await?;
    let k = key("legacy-timer");
    let low = future_time(30);
    let high = future_time(90);
    store
        .seed_legacy_for_test(&k, &[low, high], Some(1))
        .await?;

    store.remove_deferred_timer(&k, low).await?;

    assert_next_timer(&store, &k, Some(high)).await?;
    Ok(())
}

#[tokio::test]
async fn test_legacy_remove_above_min() -> color_eyre::Result<()> {
    let store = build_test_store().await?;
    let k = key("legacy-timer");
    let low = future_time(30);
    let high = future_time(90);
    store
        .seed_legacy_for_test(&k, &[low, high], Some(1))
        .await?;

    store.remove_deferred_timer(&k, high).await?;

    // Repair anchored next_timer at the true minimum; removing a
    // non-min clustering row leaves that anchor unchanged.
    assert_next_timer(&store, &k, Some(low)).await?;
    Ok(())
}

#[tokio::test]
async fn test_legacy_delete_key_wipes_partition() -> color_eyre::Result<()> {
    let store = build_test_store().await?;
    let k = key("legacy-timer");
    let t = future_time(45);
    store.seed_legacy_for_test(&k, &[t], Some(3)).await?;

    store.delete_key(&k).await?;

    assert_next_timer(&store, &k, None).await?;
    let got = store.get_next_deferred_timer(&k).await?;
    assert!(got.is_none());
    Ok(())
}

#[tokio::test]
async fn test_legacy_set_retry_count_triggers_repair() -> color_eyre::Result<()> {
    let store = build_test_store().await?;
    let k = key("legacy-timer");
    let t = future_time(60);
    store.seed_legacy_for_test(&k, &[t], Some(2)).await?;

    // set_retry_count now reads via resolve_cache_or_read so it can
    // no-op on a truly empty partition (no orphan creation). On a
    // legacy partition this triggers eager repair: next_timer is
    // populated and retry_count is updated.
    store.set_retry_count(&k, 9).await?;
    assert_next_timer(&store, &k, Some(t)).await?;

    // Subsequent read serves from cache with the repaired state.
    let got = store.get_next_deferred_timer(&k).await?;
    let (trigger, rc, _) = got.ok_or_else(|| eyre!("expected timer"))?;
    assert_eq!(trigger.time, t);
    assert_eq!(rc, 9);

    assert_next_timer(&store, &k, Some(t)).await?;
    Ok(())
}

#[tokio::test]
async fn test_live_tail_repairs_expired_hint_and_retry_count() -> color_eyre::Result<()> {
    let store = build_test_store().await?;
    let k = key("legacy-timer");
    let t = future_time(60);
    store.seed_legacy_for_test(&k, &[t], None).await?;
    let (trigger, count, successor) = store
        .get_next_deferred_timer(&k)
        .await?
        .ok_or_else(|| eyre!("the queue lost its live tail"))?;
    assert_eq!((trigger.time, trigger.tag, count), (t, 0_i32, 0_u32));
    assert!(matches!(successor, Successor::Empty));
    assert_next_timer(&store, &k, Some(t)).await
}

/// The previous writer's hint is readable after upgrade. The previous
/// reader sees the replacement tag after the successor has drained.
#[tokio::test]
async fn a_legacy_reader_sees_the_tag_after_the_successor_drains() -> color_eyre::Result<()> {
    let store = build_test_store().await?;
    let key = key("legacy-hint");
    let segment = store.segment_id().await?;
    let earlier = future_time(30);
    let time = future_time(60);
    let later = future_time(120);
    let hint = LegacyHint {
        time,
        span: HashMap::new(),
        tag: Some(17_i32),
    };
    let cql = format!(
        "INSERT INTO {TEST_KEYSPACE}.{TABLE_DEFERRED_TIMERS} (segment_id, key, original_time, \
         span, tag, retry_count, next_timer) VALUES (?, ?, ?, ?, ?, ?, ?) USING TTL ?"
    );
    store
        .session()
        .query_unpaged(
            cql,
            (
                segment,
                key.as_ref(),
                time,
                &hint.span,
                hint.tag,
                3_i32,
                &hint,
                store.store.calculate_ttl(time),
            ),
        )
        .await?;

    let (head, count, successor) = store
        .get_next_deferred_timer(&key)
        .await?
        .ok_or_else(|| eyre!("the legacy hint lost its delivery"))?;
    assert_eq!((head.time, head.tag, count), (time, 17_i32, 3_u32));
    assert!(matches!(successor, Successor::Empty));

    let context = sampled_remote_context();
    let window = Window {
        written: future_time(0),
        ttl: CompactDuration::new(600),
        assignment: Uuid::from_u128(1),
    };
    let next = Next {
        tag: 93,
        context: context.clone(),
    };
    store
        .set_successor(&key, time, head.tag, &Successor::Waiting(next, window))
        .await?;

    let span = assert_stored_waiting(&store, &key, &head, window, &context).await?;

    store.evict(&key);
    store.complete_retry_success(&key, time, head.tag).await?;
    assert!(!store.has_pending(&key).await?);

    let select = format!(
        "SELECT next_timer, retry_count FROM {TEST_KEYSPACE}.{TABLE_DEFERRED_TIMERS} WHERE \
         segment_id = ? AND key = ? ORDER BY original_time DESC LIMIT 1"
    );
    let raw = store
        .session()
        .query_unpaged(select, (segment, key.as_ref()))
        .await?;
    let (legacy, count) = raw.into_rows_result()?.first_row::<(LegacyHint, i32)>()?;
    assert_eq!(
        legacy,
        LegacyHint {
            time,
            span,
            tag: Some(93_i32)
        }
    );
    assert_eq!(count, 0_i32);

    // The Cassandra flag can outlive the successor. A new schedule must
    // still reach the queue after the waiting request drains.
    store.evict(&key);
    for original_time in [earlier, later] {
        let scheduled = Trigger::with_tag(
            key.clone(),
            original_time,
            TimerType::Application,
            94,
            tracing::Span::current(),
        );
        store.append_deferred_timer(&scheduled).await?;
    }
    assert_eq!(
        store.deferred_times(&key).await?,
        vec![earlier, time, later],
        "the old waiting flag suppressed a new schedule"
    );
    store.delete_key(&key).await?;
    Ok(())
}

async fn assert_stored_waiting(
    store: &CassandraTimerDeferStore,
    key: &Key,
    head: &Trigger,
    window: Window,
    context: &Context,
) -> color_eyre::Result<HashMap<String, String>> {
    let segment = store.segment_id().await?;
    let (written, _) = probed(
        store
            .session()
            .execute_unpaged(
                &store.queries.probe_time,
                (segment, key.as_ref(), head.time),
            )
            .await?,
    )?
    .ok_or_else(|| eyre!("the successor write lost its row"))?;
    let stored = written
        .successor
        .ok_or_else(|| eyre!("the row has no successor"))?;
    let (tag, span, written, ttl) = stored
        .delivery
        .ok_or_else(|| eyre!("the successor has no delivery"))?;
    assert_eq!(
        (tag, written, ttl, stored.cancelling, stored.assignment),
        (
            93_i32,
            window.written,
            window.ttl,
            None,
            Some(window.assignment)
        ),
        "the row changed the waiting successor"
    );
    assert_eq!(
        store.extract_context(&span).span().span_context(),
        context.span().span_context()
    );
    Ok(span)
}
