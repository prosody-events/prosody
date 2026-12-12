//! The producer outbox against the in-process mock cluster.

use crate::batch::Outbox;
use crate::batch::held::Sends;
use crate::batch::signal::Canceller;
use crate::codec::JsonCodec;
use crate::consumer::decode::{DecodedRecord, decode_record};
use crate::kafka::base_config;
use crate::producer::{ProducerConfiguration, ProsodyProducer};
use crate::propagator::new_propagator;
use crate::record::RecordId;
use crate::telemetry::Telemetry;
use crate::{Topic, create_mock_topic, mock_cluster_bootstrap};
use color_eyre::eyre::{Result, bail, ensure, eyre};
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::{Offset, TopicPartitionList};
use serde_json::json;
use std::sync::Arc;
use std::time::{Duration, Instant};
use uuid::Uuid;

/// The partitions of a mock topic.
const PARTITIONS: i32 = 3;

/// A held send carries its payload's event id in its identity header. A held
/// excise carries the identity that the held work derived. A consumer decodes
/// each identity from its record.
#[tokio::test]
async fn flushed_records_carry_their_identity() -> Result<()> {
    let name = format!("outbox-{}", Uuid::new_v4());
    create_mock_topic(&name).map_err(|error| eyre!(error))?;
    let config = ProducerConfiguration::builder()
        .bootstrap_servers(vec!["localhost:9094".to_owned()])
        .source_system("outbox-tests")
        .mock(true)
        .build()?;
    let outbox = Arc::new(ProsodyProducer::<JsonCodec>::new(
        &config,
        Telemetry::new().sender(),
    )?);
    let topic = Topic::from(name.as_str());

    let send = outbox.hold(topic, "key", json!({ "id": "event-1" }))?;
    ensure!(send.id == Some(RecordId::from("event-1")));
    let mut excise = outbox.excise(topic, "key")?;
    ensure!(excise.id.is_none(), "the outbox derives no identity");
    let derived = RecordId::derived(Uuid::nil(), topic, "key", 1);
    excise.id = Some(derived.clone());

    let mut sends = Sends::default();
    sends.push(send);
    sends.push(excise);
    sends.flush(&outbox, Canceller::default().signal()).await?;

    let ids = read_ids(&name, 2)?;
    ensure!(
        ids == [Some(RecordId::from("event-1")), Some(derived)],
        "the consumer decoded {ids:?}"
    );
    Ok(())
}

/// The identity headers of the first `count` records of the mock topic
/// `name`, in offset order.
fn read_ids(name: &str, count: usize) -> Result<Vec<Option<RecordId>>> {
    let consumer: BaseConsumer = base_config(mock_cluster_bootstrap(), None)
        .set("group.id", Uuid::new_v4().to_string())
        .set("enable.auto.commit", "false")
        .create()?;
    let mut assignment = TopicPartitionList::with_capacity(PARTITIONS as usize);
    for partition in 0..PARTITIONS {
        assignment.add_partition_offset(name, partition, Offset::Beginning)?;
    }
    consumer.assign(&assignment)?;

    let (propagator, mut codec) = (new_propagator(), JsonCodec::default());
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut ids = Vec::with_capacity(count);
    while ids.len() < count {
        ensure!(
            Instant::now() < deadline,
            "read {} of {count} records",
            ids.len()
        );
        let Some(message) = consumer.poll(Duration::from_millis(100)) else {
            continue;
        };
        let mut message = message?;
        let Some(record) = decode_record(&mut message, &propagator, &mut codec, None) else {
            bail!("a record did not decode");
        };
        ids.push(match record {
            DecodedRecord::Message(value) => value.record_id.clone(),
            DecodedRecord::Excise(value) => value.record_id.clone(),
        });
    }
    Ok(ids)
}
