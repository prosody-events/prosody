//! The source topic selects transactional sends to a shared destination.

use crate::baseline::{Workload, Writer, writer};
use crate::common::client::pipeline_client;
use crate::common::kafka::create_topic_with_partitions;
use crate::common::receive::expect_event;
use crate::common::{TEST_KEYSPACE, TEST_RUNTIME, test_cassandra_config};
use crate::output::{GUARD, Output};
use color_eyre::eyre::{Result, ensure, eyre};
use futures::TryStreamExt;
use prosody::Topic;
use prosody::cassandra::{CassandraStore, TABLE_PENDING_SENDS, TABLE_SEGMENTS};
use prosody::consumer::middleware::defer::segment::Segment;
use prosody::high_level::CassandraHighLevelClient;
use prosody::timers::duration::CompactDuration;
use prosody::timers::store::cassandra::CassandraTriggerStoreProvider;
use prosody::timers::store::{
    Segment as TimerSegment, SegmentVersion, TriggerStore, TriggerStoreProvider,
};
use prosody::timers::{CompactDateTime, TimerType, Trigger};
use prosody::tracing::init_test_logging;
use serde_json::json;
use std::pin::pin;
use tracing::Span;
use uuid::Uuid;

#[derive(Clone, Copy, Debug)]
enum Selection {
    Default,
    Orders,
}

/// Only orders add a marker when the client selects orders.
/// With the default selection, neither input adds a marker.
/// Assignment upgrades stored segments to V6 and keeps the live V5 timer.
/// Only an input that the client selected has a decision row. Its last clear
/// leaves empty bytes.
#[test]
fn only_selected_inputs_send_in_transactions() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        let store = CassandraStore::new(&test_cassandra_config()).await?;
        for selection in [Selection::Default, Selection::Orders] {
            with_input(async |orders| {
                with_input(async |returns| {
                    let mut notifications = Output::open().await?;
                    let result = Box::pin(check(
                        &store,
                        orders,
                        returns,
                        selection,
                        &mut notifications,
                    ))
                    .await;
                    let closed = notifications.close().await;
                    result.and(closed)
                })
                .await
            })
            .await?;
        }
        Ok(())
    })
}

/// Give each client fresh inputs so that it cannot replay the other client's
/// records.
async fn with_input<F>(run: F) -> Result<()>
where
    F: AsyncFnOnce(Topic) -> Result<()>,
{
    let (topic, admin) = create_topic_with_partitions(1).await?;
    let result = run(topic).await;
    let deleted = admin.delete_topic(&topic).await;
    result?;
    deleted?;
    Ok(())
}

async fn check(
    store: &CassandraStore,
    orders: Topic,
    returns: Topic,
    selection: Selection,
    notifications: &mut Output,
) -> Result<()> {
    let (selected, markers) = match selection {
        Selection::Default => (None, 0),
        Selection::Orders => (Some(orders), 1),
    };
    let group = Uuid::new_v4().to_string();
    let timer = |topic| TimerSegment::for_partition(&group, topic, 0, CompactDuration::new(3_600));
    let old = timer(returns);
    store
        .session()
        .query_unpaged(
            format!(
                "INSERT INTO {TEST_KEYSPACE}.{TABLE_SEGMENTS} (id, name, slab_size, version) \
                 VALUES (?, ?, ?, ?)"
            ),
            (old.id, old.name, old.slab_size, SegmentVersion::V4),
        )
        .await?;

    let live_timer = if matches!(selection, Selection::Orders) {
        let provider = Box::pin(CassandraTriggerStoreProvider::with_store(
            store.clone(),
            TEST_KEYSPACE,
        ))
        .await?;
        let segment = timer(orders);
        let trigger = Box::pin(seed_v5_timer(store, &provider, &segment)).await?;
        Some((provider, segment, trigger))
    } else {
        None
    };

    let client = pipeline_client::<Writer>(&[orders, returns], selected, &group, None).await?;
    let result = Box::pin(dispatch(&client, orders, returns, notifications, markers)).await;
    let stopped = client.shutdown().await;
    result?;
    stopped?;

    // The timer and decision tables use different IDs for the same partition.
    for topic in [orders, returns] {
        let (version,) = store
            .session()
            .query_unpaged(
                format!(
                    "SELECT version FROM {TEST_KEYSPACE}.{TABLE_SEGMENTS} WHERE id = ? LIMIT 1"
                ),
                (timer(topic).id,),
            )
            .await?
            .into_rows_result()?
            .single_row::<(SegmentVersion,)>()?;
        ensure!(
            version == SegmentVersion::V6,
            "{selection:?} left {topic} at {version:?}"
        );
        let segment = Segment::new(topic, 0, group.as_str().into());
        let row = store
            .session()
            .query_unpaged(
                format!(
                    "SELECT recovery_data FROM {TEST_KEYSPACE}.{TABLE_PENDING_SENDS} WHERE \
                     segment_id = ?"
                ),
                (segment.id(),),
            )
            .await?
            .into_rows_result()?
            .maybe_first_row::<(Vec<u8>,)>()?;
        let expected = (selected == Some(topic)).then_some((Vec::new(),));
        ensure!(
            row == expected,
            "{selection:?} left an unexpected decision row for {topic}"
        );
    }
    if let Some((provider, segment, trigger)) = live_timer {
        Box::pin(check_timer(&provider.create_store(segment), &trigger)).await?;
    }
    Ok(())
}

/// Write a live application timer in the V5 layout before assignment.
async fn seed_v5_timer(
    store: &CassandraStore,
    provider: &CassandraTriggerStoreProvider,
    segment: &TimerSegment,
) -> Result<Trigger> {
    let time = CompactDateTime::now()?.add_duration(CompactDuration::new(86_400))?;
    let trigger = Trigger::with_tag(
        "order".into(),
        time,
        TimerType::Application,
        37,
        Span::none(),
    );
    let timers = provider.create_store(segment.clone());
    timers.insert_segment().await?;
    let slab = time.epoch_seconds() / segment.slab_size.seconds();
    store
        .session()
        .query_unpaged(
            format!("INSERT INTO {TEST_KEYSPACE}.{TABLE_SEGMENTS} (id, slab_id) VALUES (?, ?)"),
            (segment.id, slab.cast_signed()),
        )
        .await?;
    timers.add_trigger(trigger.clone()).await?;
    Box::pin(check_timer(
        &provider.create_store(segment.clone()),
        &trigger,
    ))
    .await?;
    Ok(trigger)
}

/// Use a fresh store to read both indexes and the slab entry from Cassandra.
async fn check_timer(timers: &impl TriggerStore, trigger: &Trigger) -> Result<()> {
    let slab = trigger.time.epoch_seconds() / timers.slab_size().seconds();
    let mut slabs = pin!(timers.get_slab_range(slab..=slab));
    let mut by_slab = pin!(timers.get_slab_triggers_all_types(slab));
    let mut by_key = pin!(timers.get_key_triggers(trigger.timer_type, &trigger.key));
    let (registered, slab_trigger, key_trigger) =
        tokio::try_join!(slabs.try_next(), by_slab.try_next(), by_key.try_next())?;
    ensure!(registered == Some(slab), "the V5 timer slab is missing");
    for (index, actual) in [("slab", slab_trigger), ("key", key_trigger)] {
        ensure!(
            actual
                .as_ref()
                .is_some_and(|actual| actual == trigger && actual.tag == trigger.tag),
            "the V5 timer changed in the {index} index: {actual:?}"
        );
    }
    Ok(())
}

/// Wait for each call to settle before the next input arrives.
/// The marker count then identifies the transaction of that input alone.
async fn dispatch(
    client: &CassandraHighLevelClient<Writer>,
    orders: Topic,
    returns: Topic,
    notifications: &mut Output,
    order_markers: i64,
) -> Result<()> {
    let (handler, mut settles) = writer(client, Workload::Held, notifications.topic, 2).await?;
    client.subscribe(handler).await?;

    let mut previous = 0;
    for (input, key, expected) in [(orders, "order", order_markers), (returns, "return", 0)] {
        let payload = json!({ "id": Uuid::new_v4().to_string(), "seq": key });
        client.send(input, key, payload).await?;
        expect_event(&mut settles, GUARD)
            .await?
            .map_err(|category| eyre!("the {key} handler failed with {category:?}"))?;

        let (actual, payload) = notifications.next().await?;
        ensure!(
            actual == key && payload["seq"] == key,
            "expected {key}, got {actual} with {payload}"
        );
        let total = notifications.markers().await?;
        let added = total - previous;
        ensure!(
            added == expected,
            "{key} added {added} markers, expected {expected}"
        );
        previous = total;
    }
    Ok(())
}
