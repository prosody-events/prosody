//! The producer outbox against the in-process mock cluster.

use crate::batch::Outbox;
use crate::batch::held::Sends;
use crate::batch::signal::Canceller;
use crate::codec::JsonCodec;
use crate::consumer::decode::{DecodedRecord, decode_record};
use crate::kafka::base_config;
use crate::producer::{ProducerConfiguration, ProsodyProducer};
use crate::propagator::new_propagator;
use crate::record::{RecordId, Sender};
use crate::telemetry::Telemetry;
use crate::{Topic, create_mock_topic, mock_cluster_bootstrap};
use color_eyre::eyre::{Result, bail, ensure, eyre};
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::{Offset, TopicPartitionList};
use serde_json::json;
use std::collections::HashSet;
use std::sync::Arc;
use std::time::{Duration, Instant};
use uuid::Uuid;

/// The partitions of a mock topic.
const PARTITIONS: i32 = 3;

/// Each record that the producer writes carries its identity header: the
/// payload's event id when it has one. Otherwise a held send or excise takes
/// the identity that its origin and content derive, and each direct send or
/// excise takes a
/// new version 4 UUID. A consumer decodes each identity from its record, and
/// an empty identity as none.
#[tokio::test]
async fn every_record_carries_its_identity() -> Result<()> {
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
    let given = |n| Sender::Handler {
        source: Uuid::nil(),
        sends: n,
    };

    let mut sends = Sends::default();
    sends.push(outbox.hold(topic, "key", given(0), json!({ "id": "event-1" }))?);
    sends.push(outbox.hold(topic, "key", given(1), json!({ "n": 1_i32 }))?);
    sends.push(outbox.excise(topic, "key", given(2))?);
    sends.flush(&outbox, Canceller::default().signal()).await?;
    outbox
        .send([], topic, "key", json!({ "id": "event-2" }))
        .await?;
    outbox.send([], topic, "key", json!({ "n": 4_i32 })).await?;
    outbox.send([], topic, "key", json!({ "n": 4_i32 })).await?;
    ProsodyProducer::excise(&outbox, [], topic, "key").await?;
    outbox.send([], topic, "key", json!({ "id": "" })).await?;

    let mut ids = read_ids(&name, 8)?;
    let empty = ids.pop().flatten();
    ensure!(empty.is_none(), "an empty identity decoded as {empty:?}");
    let (held, direct) = ids.split_at(4);
    let expected = [
        Some(RecordId::from("event-1")),
        Some(RecordId::derived(
            given(1),
            topic,
            "key",
            Some(br#"{"n":1}"#),
        )),
        Some(RecordId::derived(given(2), topic, "key", None)),
        Some(RecordId::from("event-2")),
    ];
    ensure!(held == expected, "the consumer decoded {ids:?}");

    let fresh = direct
        .iter()
        .map(|id| Uuid::parse_str(id.as_ref().map_or("", RecordId::as_str)))
        .collect::<Result<HashSet<_>, _>>()?;
    ensure!(
        fresh.len() == direct.len(),
        "two direct sends share an identity: {ids:?}"
    );
    ensure!(
        fresh.iter().all(|id| id.get_version_num() == 4),
        "a direct identity is not a version 4 UUID: {ids:?}"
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
    for partition in 0_i32..PARTITIONS {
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
