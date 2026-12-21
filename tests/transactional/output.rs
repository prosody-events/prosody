//! An output partition, a `read_committed` reader of it, and the count of its
//! Kafka transaction markers.

use crate::common::kafka::{BOOTSTRAP, create_topic_with_partitions};
use color_eyre::eyre::{Result, ensure, eyre};
use prosody::Topic;
use prosody::admin::ProsodyAdminClient;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::{Message, Offset, TopicPartitionList};
use serde_json::Value;
use std::time::Duration;
use tokio::time::timeout;
use uuid::Uuid;

/// The hang-guard of each wait. It detects a hang and is never the assertion.
pub(crate) const GUARD: Duration = Duration::from_mins(1);

/// The key of the record that ends a marker count.
const SENTINEL: &str = "sentinel";

/// A one-partition output topic and a reader of it that sees only committed
/// records.
pub(crate) struct Output {
    pub(crate) topic: Topic,
    admin: &'static ProsodyAdminClient,
    reader: StreamConsumer,
    /// The data records that the reader returned.
    read: i64,
}

impl Output {
    /// Creates the output topic and a `read_committed` reader of it from the
    /// start.
    pub(crate) async fn open() -> Result<Self> {
        let (topic, admin) = create_topic_with_partitions(1).await?;
        match Self::new(topic, admin) {
            Ok(output) => Ok(output),
            Err(error) => {
                admin.delete_topic(&topic).await?;
                Err(error)
            }
        }
    }

    fn new(topic: Topic, admin: &'static ProsodyAdminClient) -> Result<Self> {
        let reader: StreamConsumer = ClientConfig::new()
            .set("bootstrap.servers", BOOTSTRAP)
            .set("group.id", Uuid::new_v4().to_string())
            .set("enable.auto.commit", "false")
            .set("isolation.level", "read_committed")
            .create()?;
        let mut assignment = TopicPartitionList::new();
        assignment.add_partition_offset(&topic, 0, Offset::Beginning)?;
        reader.assign(&assignment)?;
        Ok(Self {
            topic,
            admin,
            reader,
            read: 0,
        })
    }

    /// The key and the payload of the next committed record.
    pub(crate) async fn next(&mut self) -> Result<(String, Value)> {
        let message = timeout(GUARD, self.reader.recv())
            .await
            .map_err(|_| eyre!("no output record arrived"))??;
        self.read += 1;
        let key = String::from_utf8(message.key().unwrap_or_default().to_vec())?;
        let bytes = message
            .payload()
            .ok_or_else(|| eyre!("an output record has no payload"))?;
        Ok((key, serde_json::from_slice(bytes)?))
    }

    /// The offsets of the partition that a `read_committed` reader never
    /// sees. Wait for each writer to settle and read all expected records
    /// first.
    ///
    /// Each transaction writes one control marker, which takes an offset and
    /// never reaches a reader. Each record of an aborted transaction also
    /// stays hidden, so the count equals the markers only when no
    /// transaction aborted. Each count includes all previous markers.
    /// The next record must be the sentinel. An extra record fails the test.
    pub(crate) async fn markers(&mut self) -> Result<i64> {
        let producer: FutureProducer = ClientConfig::new()
            .set("bootstrap.servers", BOOTSTRAP)
            .create()?;
        let record = FutureRecord::to(&self.topic)
            .partition(0)
            .key(SENTINEL)
            .payload("{}");
        let sentinel = producer
            .send(record, GUARD)
            .await
            .map_err(|(error, _)| error)?
            .offset;
        let (key, _) = self.next().await?;
        ensure!(key == SENTINEL, "unexpected output record for {key}");
        Ok(sentinel + 1 - self.read)
    }

    /// Deletes the output topic.
    pub(crate) async fn close(self) -> Result<()> {
        Ok(self.admin.delete_topic(&self.topic).await?)
    }
}
