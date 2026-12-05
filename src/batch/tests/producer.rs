//! The producer outbox against the in-process mock cluster.

use crate::batch::Outbox;
use crate::batch::effects::Sends;
use crate::batch::signal::Clock;
use crate::codec::JsonCodec;
use crate::producer::{ProducerConfiguration, ProsodyProducer};
use crate::telemetry::Telemetry;
use crate::{Topic, create_mock_topic};
use color_eyre::eyre::{Result, bail, ensure, eyre};
use serde_json::json;
use std::sync::Arc;
use uuid::Uuid;

/// A held send reaches the broker through the producer's queue. Its event id
/// then joins the duplicate cache, so a second send of that id holds nothing.
/// A held excise reaches the broker too.
#[tokio::test]
async fn a_flushed_send_joins_the_duplicate_cache() -> Result<()> {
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
    let payload = json!({ "id": "event-1", "value": 1_i32 });

    let Some(record) = outbox.hold(topic, "key", payload.clone())? else {
        bail!("the first send of an event id must hold a record");
    };
    let Some(id) = record.id else {
        bail!("a payload with an id must give the record a duplicate hash");
    };
    ensure!(!outbox.sent(id), "the record is not sent yet");

    let mut sends = Sends::default();
    sends.push(record);
    let clock = Clock::default();
    sends.flush(&outbox, clock.signal()).await?;
    ensure!(
        sends.is_empty(),
        "the flush must remove the confirmed record"
    );
    ensure!(
        outbox.sent(id),
        "the confirmed record must join the duplicate cache"
    );
    ensure!(outbox.hold(topic, "key", payload)?.is_none());

    let excise = outbox.excise(topic, "key")?;
    ensure!(excise.payload.is_none() && excise.id.is_none());
    sends.push(excise);
    sends.flush(&outbox, clock.signal()).await?;
    ensure!(
        sends.is_empty(),
        "the flush must remove the confirmed excise"
    );
    Ok(())
}
