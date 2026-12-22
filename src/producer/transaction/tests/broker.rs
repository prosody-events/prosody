//! Transactions against the Kafka broker of `docker-compose.yaml`.

use super::{Owner, record};
use crate::batch::Record;
use crate::codec::JsonCodec;
use crate::decision::limits::CLIENT;
use crate::kafka::base_config;
use crate::producer::transaction::{
    Coordinates, KafkaFactory, LeaseError, Requester, TransactionConfiguration, Transactions,
};
use crate::producer::{ProducerConfiguration, ProsodyProducer};
use crate::telemetry::Telemetry;
use crate::test_util::kafka::{BOOTSTRAP, with_topic};
use crate::{KafkaCluster, Topic};
use color_eyre::Result;
use color_eyre::eyre::ensure;
use futures::poll;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::message::Message;
use rdkafka::{Offset, TopicPartitionList};
use serde_json::json;
use std::collections::HashSet;
use std::num::NonZeroU16;
use std::pin::pin;
use std::time::{Duration, Instant};
use uuid::Uuid;

/// The partitions of each test topic.
const PARTITIONS: u16 = 3;

/// A `read_committed` reader sees the records of a committed transaction at
/// the coordinates that the send placed, and never sees the records of an
/// aborted one. While the only producer is leased, a second request waits,
/// an ordinary send still completes, and a revoke stops the waiter.
///
/// Falsify: return the coordinates of another record, commit in place of the
/// abort, or send the transactional records through the ordinary producer.
#[tokio::test]
async fn read_committed_sees_only_committed_sends() -> Result<()> {
    let name = format!("transactions-{}", Uuid::new_v4());
    with_topic(&name, PARTITIONS, async |name| {
        let topic = Topic::from(name);
        let kafka = KafkaCluster::new(vec![BOOTSTRAP.to_owned()])?;
        let config = ProducerConfiguration::builder()
            .source_system("transaction-tests")
            .build(&kafka)?;
        let transactions = TransactionConfiguration {
            max_concurrent_transactions: NonZeroU16::MIN,
            timeout: Duration::from_secs(30),
            capacity: CLIENT,
        };
        let factory =
            KafkaFactory::<JsonCodec>::new(&config, &transactions, Telemetry::new().sender())?;
        let pool = Transactions::new(factory, transactions)?;
        let ordinary = ProsodyProducer::<JsonCodec>::new(&config, Telemetry::new().sender())?;
        let requester = pool.requester(Owner::default());

        let aborted = (0_u8..4)
            .map(|n| record(topic, &format!("aborted-{n}"), Some(16)))
            .collect::<Vec<_>>();
        let lease = requester.begin(pool.reserve(&aborted).await?).await?;
        let lease = lease
            .send(&aborted, drop)
            .await
            .map_err(|failed| failed.error)?;

        let waiter = Owner::default();
        let waiting_requester = pool.requester(waiter.clone());
        let mut waiting = pin!(waiting_requester.begin(pool.reserve(&[]).await?));
        ensure!(poll!(waiting.as_mut()).is_pending(), "a second lease ran");
        ordinary
            .send([], topic, "ordinary", json!({ "n": 1_i32 }))
            .await?;
        waiter.revoked.cancel();
        let revoked = waiting.await;
        ensure!(
            matches!(revoked, Err(LeaseError::Revoked)),
            "{:?}",
            revoked.as_ref().err()
        );
        lease.abort().await?;

        let committed = (0..12)
            .map(|n| record(topic, &format!("committed-{n}"), (n % 3 > 0).then_some(n)))
            .collect::<Vec<_>>();
        let coordinates = send_and_commit(&requester, &pool, &committed).await?;
        ensure!(
            coordinates.len() == committed.len(),
            "a record has no coordinates"
        );

        let read = read_committed(name, committed.len() + 1)?;
        let keys = committed.iter().map(|record| record.key.to_string());
        let expected = keys.zip(coordinates).collect::<HashSet<_>>();
        let delivered = read
            .iter()
            .filter(|(key, _)| key.starts_with("committed-"))
            .cloned()
            .collect::<HashSet<_>>();
        ensure!(delivered == expected, "read {read:?}");
        ensure!(
            read.iter().any(|(key, _)| key == "ordinary"),
            "the ordinary record is missing: {read:?}"
        );
        ensure!(
            !read.iter().any(|(key, _)| key.starts_with("aborted-")),
            "an aborted record is visible: {read:?}"
        );
        Ok(())
    })
    .await
}

async fn send_and_commit(
    requester: &Requester<KafkaFactory<JsonCodec>, Owner>,
    pool: &Transactions<KafkaFactory<JsonCodec>>,
    records: &[Record],
) -> Result<Vec<Coordinates>> {
    let lease = requester.begin(pool.reserve(records).await?).await?;
    let mut coordinates = Vec::with_capacity(records.len());
    let lease = lease
        .send(records, |placed| coordinates.push(placed))
        .await
        .map_err(|failed| failed.error)?;
    lease.commit().await?;
    Ok(coordinates)
}

/// The key and coordinates of the first `count` records of `name` that a
/// `read_committed` reader sees.
fn read_committed(name: &str, count: usize) -> Result<Vec<(String, Coordinates)>> {
    let consumer: BaseConsumer = base_config(BOOTSTRAP.to_owned(), None)
        .set("group.id", Uuid::new_v4().to_string())
        .set("enable.auto.commit", "false")
        .set("isolation.level", "read_committed")
        .create()?;
    let mut assignment = TopicPartitionList::with_capacity(PARTITIONS.into());
    for partition in 0_i32..i32::from(PARTITIONS) {
        assignment.add_partition_offset(name, partition, Offset::Beginning)?;
    }
    consumer.assign(&assignment)?;

    let topic = Topic::from(name);
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut read = Vec::with_capacity(count);
    while read.len() < count {
        ensure!(Instant::now() < deadline, "read {read:?} of {count}");
        let Some(message) = consumer.poll(Duration::from_millis(100)) else {
            continue;
        };
        let message = message?;
        let key = String::from_utf8_lossy(message.key().unwrap_or_default()).into_owned();
        let coordinates = Coordinates::new(topic, message.partition(), message.offset())?;
        read.push((key, coordinates));
    }
    Ok(read)
}
