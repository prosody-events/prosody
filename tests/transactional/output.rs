//! The pieces that the checks share: an output partition with a
//! `read_committed` reader, and a pipeline client.

use crate::common::kafka::{BOOTSTRAP, create_topic_with_partitions};
use crate::common::{test_cassandra_config, test_peer_config};
use color_eyre::eyre::{Result, eyre};
use prosody::admin::ProsodyAdminClient;
use prosody::consumer::ConsumerConfiguration;
use prosody::high_level::mode::Mode;
use prosody::high_level::{CassandraHighLevelClient, ClientHandler, ConsumerBuilders};
use prosody::producer::ProducerConfiguration;
use prosody::{EventIdentity, Topic};
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::{Message, Offset, TopicPartitionList};
use serde_json::Value;
use std::time::Duration;
use tokio::task::block_in_place;
use tokio::time::timeout;
use uuid::Uuid;

/// The hang-guard of each wait. It detects a hang and is never the assertion.
pub(crate) const GUARD: Duration = Duration::from_mins(1);

/// A one-partition output topic and a reader of it that sees only committed
/// records.
pub(crate) struct Output {
    pub(crate) topic: Topic,
    admin: &'static ProsodyAdminClient,
    reader: StreamConsumer,
}

impl Output {
    /// Creates the output topic and a `read_committed` reader of it from the
    /// start.
    pub(crate) async fn open() -> Result<Self> {
        let (topic, admin) = create_topic_with_partitions(1).await?;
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
        })
    }

    /// The key and the payload of the next committed record.
    pub(crate) async fn next(&self) -> Result<(String, Value)> {
        let message = timeout(GUARD, self.reader.recv())
            .await
            .map_err(|_| eyre!("no output record arrived"))??;
        let key = String::from_utf8(message.key().unwrap_or_default().to_vec())?;
        let bytes = message
            .payload()
            .ok_or_else(|| eyre!("an output record has no payload"))?;
        Ok((key, serde_json::from_slice(bytes)?))
    }

    /// The offset span of the partition: its data records plus its control
    /// markers. Each Kafka transaction writes one control marker.
    pub(crate) fn span(&self) -> Result<i64> {
        let (low, high) = block_in_place(|| self.reader.fetch_watermarks(&self.topic, 0, GUARD))?;
        Ok(high - low)
    }

    /// Deletes the output topic.
    pub(crate) async fn close(self) -> Result<()> {
        Ok(self.admin.delete_topic(&self.topic).await?)
    }
}

/// A Cassandra pipeline client for `sources`, in a fresh consumer group.
pub(crate) async fn client<T>(sources: &[Topic]) -> Result<CassandraHighLevelClient<T>>
where
    T: ClientHandler,
    T::Payload: EventIdentity + Clone,
{
    let mut producer = ProducerConfiguration::builder();
    producer
        .bootstrap_servers(vec![BOOTSTRAP.to_owned()])
        .source_system("tx-check");
    let mut consumer = ConsumerConfiguration::builder();
    consumer
        .bootstrap_servers(vec![BOOTSTRAP.to_owned()])
        .group_id(Uuid::new_v4().to_string())
        .probe_port(None)
        .subscribed_topics(sources.iter().map(Topic::to_string).collect::<Vec<_>>());
    let consumers = ConsumerBuilders {
        consumer,
        peer: test_peer_config()?,
        ..ConsumerBuilders::new()?
    };
    Ok(Box::pin(CassandraHighLevelClient::new(
        test_cassandra_config(),
        Mode::Pipeline,
        &mut producer,
        &consumers,
    ))
    .await?)
}
