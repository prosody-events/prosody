//! A V6 retry can expire before the queue row it must cover.

use super::*;
use crate::Key;
use crate::cassandra::TABLE_TYPED_SLABS;
use crate::consumer::middleware::defer::timer::store::cassandra::tests::build_test_store;
use crate::consumer::partition::ShutdownPhase;
use crate::state::marker::StageId;
use crate::telemetry::Telemetry;
use crate::test_util::{TEST_KEYSPACE, test_cassandra_store};
use crate::timers::retry::RetryWrite;
use crate::timers::store::cassandra::CassandraTriggerStoreProvider;
use crate::timers::store::{SegmentVersion, TriggerStoreProvider};
use crate::timers::test_support::{setup_timer_manager_with_store, test_segment};
use crate::timers::{CompactDateTime, TimerType, Trigger};
use color_eyre::eyre::{OptionExt, Result};
use tracing::Span;

#[tokio::test]
async fn a_short_v6_retry_covers_the_state_drain() -> Result<()> {
    let key = Key::from("short-retry");
    let queue = build_test_store().await?;
    let time = CompactDateTime::from(120_u32);
    queue.seed_timer(&key, time, Some(17_i32), 300_i32).await?;
    let selected = queue
        .get_next_deferred_timer(&key)
        .await?
        .ok_or_eyre("missing selected timer")?;
    let required = selected.remaining();
    let db = test_cassandra_store().await?;
    let provider = CassandraTriggerStoreProvider::with_store(db.clone(), TEST_KEYSPACE).await?;
    let mut segment = test_segment("short-retry", 60_u32);
    segment.version = SegmentVersion::V7;
    let store = provider
        .create_store(segment.clone())
        .with_queue(queue.clone());
    let (_stream, manager, _shutdown) =
        setup_timer_manager_with_store(store, ShutdownPhase::default(), &Telemetry::new()).await?;
    let slot = RetrySlot {
        trigger: Trigger::new(key.clone(), time, TimerType::DeferredTimer, Span::none()),
        expires: CompactDateTime::now()?.add_duration(CompactDuration::new(120))?,
        completion: None,
    };
    manager
        .store()
        .write_retry(&slot, RetryWrite::Replace(None))
        .await?;
    let plan = TimerPlan {
        request: FinalTimer {
            selected,
            next: None,
            retry_time: time,
        },
        authority: Some(Authority::State(StageId::new())),
        window: CompactDuration::MIN,
    };
    let change = plan
        .prepare(&manager, slot)
        .await
        .ok_or_eyre("short retry blocked the drain")?;
    assert!(change.drains());

    let cold = provider.create_store(segment.clone());
    let saved = cold.retry_slot(&key).await?.ok_or_eyre("lost retry")?;
    assert!(
        saved.expires.compact_duration_from_now()? >= required,
        "short retry slot"
    );
    let (ttl, tag) = db
        .session()
        .query_unpaged(
            format!(
                "SELECT TTL(tag), tag FROM {TEST_KEYSPACE}.{TABLE_TYPED_SLABS} WHERE segment_id = \
                 ? AND slab_size = ? AND id = ?"
            ),
            (segment.id, segment.slab_size, 2_i32),
        )
        .await?
        .into_rows_result()?
        .single_row::<(i32, i32)>()?;
    assert_eq!(tag, saved.trigger.tag);
    assert!(ttl >= i32::from(required), "short retry wakeup");
    queue.finish(change).await?;
    cold.remove_retry(&key, time).await?;
    Ok(())
}
