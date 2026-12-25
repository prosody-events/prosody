//! The close of the consumer during a Kafka outage.

use super::{CLOSE_LIMIT, close};
use crate::consumer::Managers;
use crate::kafka::{LogContext, base_config};
use color_eyre::Result;
use color_eyre::eyre::ensure;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::mocking::MockCluster;
use rdkafka::producer::{FutureProducer, FutureRecord};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::task::block_in_place;

/// The only broker of the mock cluster.
const BROKER: i32 = 1;

/// The delay of each answer after the outage starts. No test waits for it.
const OUTAGE: Duration = Duration::from_hours(1);

/// The hang guard of the group join.
const GUARD: Duration = Duration::from_secs(30);

/// The broker stops answering while the consumer holds an offset to commit, so
/// the client cannot leave its group. The shutdown continues within the limit.
///
/// Falsify: drop the client on the poll thread.
#[tokio::test(flavor = "multi_thread")]
async fn a_consumer_closes_within_its_limit_during_an_outage() -> Result<()> {
    let cluster = MockCluster::new(BROKER)?;
    cluster.create_topic("close", 1, 1)?;
    let bootstrap = cluster.bootstrap_servers();
    let producer: FutureProducer = base_config(&bootstrap, None).create()?;
    let record = FutureRecord::to("close").key("key").payload("{}");
    producer
        .send(record, GUARD)
        .await
        .map_err(|(error, _)| error)?;
    let consumer: BaseConsumer<LogContext> = base_config(bootstrap, None)
        .set("auto.offset.reset", "earliest")
        .set("enable.auto.offset.store", "false")
        .set("group.id", "close")
        .set("group.protocol", "consumer")
        .create_with_context(LogContext)?;
    consumer.subscribe(&["close"])?;
    let elapsed = block_in_place(|| {
        let joining = Instant::now();
        loop {
            ensure!(joining.elapsed() < GUARD, "the consumer read no record");
            if let Some(message) = consumer.poll(Duration::from_millis(100)) {
                consumer.store_offset_from_message(&message?)?;
                break;
            }
        }
        cluster.broker_round_trip_time(BROKER, OUTAGE)?;
        let closing = Instant::now();
        close(Arc::new(consumer), &Managers::default());
        Ok::<_, color_eyre::Report>(closing.elapsed())
    })?;
    ensure!(
        elapsed < CLOSE_LIMIT + Duration::from_secs(2),
        "the close took {elapsed:?}"
    );
    Ok(())
}
