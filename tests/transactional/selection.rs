//! The source topic selects transactional sends to a shared destination.

use crate::baseline::{Workload, Writer, writer};
use crate::common::client::pipeline_client;
use crate::common::kafka::create_topic_with_partitions;
use crate::common::receive::expect_event;
use crate::common::{TEST_KEYSPACE, TEST_RUNTIME, test_cassandra_config};
use crate::output::{GUARD, Output};
use color_eyre::eyre::{Result, ensure, eyre};
use prosody::Topic;
use prosody::cassandra::{CassandraStore, TABLE_PENDING_SENDS, TABLE_SEGMENTS};
use prosody::consumer::middleware::defer::segment::Segment;
use prosody::high_level::CassandraHighLevelClient;
use prosody::timers::duration::CompactDuration;
use prosody::timers::store::{Segment as TimerSegment, SegmentVersion};
use prosody::tracing::init_test_logging;
use serde_json::json;
use uuid::Uuid;

#[derive(Clone, Copy, Debug)]
enum Selection {
    Default,
    Orders,
}

/// Only orders add a marker when the client selects orders.
/// With the default selection, neither input adds a marker.
/// Each client acquires a new segment and upgrades an older one to V7.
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
    let version = match selection {
        Selection::Default => SegmentVersion::V4,
        Selection::Orders => {
            // The unselected input already has an idle V6 decision row.
            let segment = Segment::new(returns, 0, group.as_str().into());
            store
                .session()
                .query_unpaged(
                    format!(
                        "INSERT INTO {TEST_KEYSPACE}.{TABLE_PENDING_SENDS} \
                         (segment_id, recovery_data) VALUES (?, 0x)"
                    ),
                    (segment.id(),),
                )
                .await?;
            SegmentVersion::V6
        }
    };
    store
        .session()
        .query_unpaged(
            format!(
                "INSERT INTO {TEST_KEYSPACE}.{TABLE_SEGMENTS} (id, name, slab_size, version) \
                 VALUES (?, ?, ?, ?)"
            ),
            (old.id, old.name, old.slab_size, version),
        )
        .await?;

    let client = pipeline_client::<Writer>(&[orders, returns], selected, &group).await?;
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
            version == SegmentVersion::V7,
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
            .maybe_first_row::<(Option<Vec<u8>>,)>()?;
        ensure!(
            matches!(row, Some((Some(data),)) if data.is_empty()),
            "{selection:?} left {topic} without an idle row"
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
