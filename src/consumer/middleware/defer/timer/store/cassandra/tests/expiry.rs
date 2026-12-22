//! A V6 hint can have more time left than the row that it names.

use super::*;
use crate::cassandra::TABLE_DEFERRED_TIMERS;
use crate::test_util::sampled_remote_context;
use color_eyre::eyre::eyre;

#[tokio::test]
async fn a_tagged_hint_cannot_revive_an_expired_row() -> color_eyre::Result<()> {
    let store = build_test_store().await?;
    let key = key("v6-expiry");
    let segment = store.segment_id().await?;
    let head = LegacyHint {
        time: CompactDateTime::from(10_u32),
        tag: Some(31_i32),
        span: HashMap::new(),
    };
    let mut span = store.span_map_from_context(&sampled_remote_context());
    span.insert("vendor".to_owned(), "opaque".to_owned());
    let tail = LegacyHint {
        time: CompactDateTime::from(11_u32),
        tag: Some(32_i32),
        span,
    };
    let ttl = 180_i32;
    for row in [&head, &tail] {
        store
            .session()
            .execute_unpaged(
                &store.queries.put,
                (
                    segment,
                    key.as_ref(),
                    row.time,
                    &row.span,
                    row.tag,
                    Unset,
                    Unset,
                    Unset,
                    ttl,
                ),
            )
            .await?;
    }

    // V6 renewed the hint when it removed the previous head.
    let update = format!(
        "UPDATE {TEST_KEYSPACE}.{TABLE_DEFERRED_TIMERS} USING TTL 7200 SET next_timer = ?, \
         retry_count = ? WHERE segment_id = ? AND key = ?"
    );
    store
        .session()
        .query_unpaged(update, (&head, 2_i32, segment, key.as_ref()))
        .await?;
    let first = store
        .get_next_deferred_timer(&key)
        .await?
        .ok_or_else(|| eyre!("the live V6 head disappeared"))?;
    assert_eq!(first.trigger.time, head.time);
    assert!(
        first.remaining().seconds() <= ttl.cast_unsigned(),
        "the cached head inherited the hint TTL"
    );

    // Reproduce the cells left after the head expires and the owner restarts.
    store
        .session()
        .execute_unpaged(
            &store.queries.remove_deferred_timer,
            (segment, key.as_ref(), head.time),
        )
        .await?;
    store.evict(&key);
    let selected = store
        .get_next_deferred_timer(&key)
        .await?
        .ok_or_else(|| eyre!("the live tail disappeared"))?;
    assert_eq!(
        (selected.trigger.time, selected.trigger.tag),
        (tail.time, 32_i32),
        "the tagged hint revived the expired delivery"
    );
    assert_eq!(selected.retry_count, 2_u32);

    let read = format!(
        "SELECT next_timer, TTL(next_timer) FROM {TEST_KEYSPACE}.{TABLE_DEFERRED_TIMERS} WHERE \
         segment_id = ? AND key = ?"
    );
    let (repaired, seconds) = store
        .session()
        .query_unpaged(read, (segment, key.as_ref()))
        .await?
        .into_rows_result()?
        .first_row::<(LegacyHint, i32)>()?;
    assert_eq!(repaired, tail, "the repair changed the live delivery");
    assert!(
        (ttl - 60_i32..=ttl).contains(&seconds),
        "the repair changed the expiry"
    );
    store.delete_key(&key).await?;
    Ok(())
}
