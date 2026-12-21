//! The source topic selects transactional sends to a shared destination.

use crate::baseline::{Workload, Writer, writer};
use crate::common::TEST_RUNTIME;
use crate::common::client::pipeline_client;
use crate::common::kafka::create_topic_with_partitions;
use crate::common::receive::expect_event;
use crate::output::{GUARD, Output};
use color_eyre::eyre::{Result, ensure, eyre};
use prosody::Topic;
use prosody::high_level::CassandraHighLevelClient;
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
#[test]
fn only_selected_inputs_send_in_transactions() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        for selection in [Selection::Default, Selection::Orders] {
            with_input(async |orders| {
                with_input(async |returns| {
                    let mut notifications = Output::open().await?;
                    let result =
                        Box::pin(check(orders, returns, selection, &mut notifications)).await;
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
    orders: Topic,
    returns: Topic,
    selection: Selection,
    notifications: &mut Output,
) -> Result<()> {
    let (selected, markers) = match selection {
        Selection::Default => (None, 0),
        Selection::Orders => (Some(orders), 1),
    };
    let client = pipeline_client::<Writer>(&[orders, returns], selected).await?;
    let result = Box::pin(dispatch(&client, orders, returns, notifications, markers)).await;
    let stopped = client.shutdown().await;
    result?;
    stopped?;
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
