//! Tests of record identity from the producer to the consumer.
//!
//! The producer sends every record with its identity. The dedup filter of a
//! pipeline consumer skips a record whose identity it already processed for
//! the same key. A record's identity is its event id, else the identity that
//! its sender gives.

#![recursion_limit = "512"]

use color_eyre::eyre::{self, ensure};
use eyre::Result;
use prosody::admin::{AdminConfiguration, ProsodyAdminClient, TopicConfiguration};
use prosody::consumer::middleware::deduplication::DeduplicationConfigurationBuilder;
use prosody::consumer::middleware::defer::DeferConfigurationBuilder;
use prosody::consumer::middleware::monopolization::MonopolizationConfigurationBuilder;
use prosody::consumer::middleware::retry::RetryConfigurationBuilder;
use prosody::consumer::middleware::scheduler::SchedulerConfigurationBuilder;
use prosody::consumer::middleware::timeout::TimeoutConfigurationBuilder;
use prosody::consumer::{
    CommonConfiguration, ConsumerConfiguration, ConsumerSetup, KeyedStateConfiguration,
    PipelineMiddlewareConfiguration, ProsodyConsumer,
};
use prosody::producer::{ProducerConfiguration, ProsodyProducer};

use prosody::telemetry::Telemetry;
use prosody::tracing::init_test_logging;
use prosody::{JsonCodec, RecordId, Topic};
use serde_json::{Value, json};

type Payload = Value;
use std::time::Duration;
use tokio::sync::mpsc::{Receiver, channel};
use tokio::time::timeout;
use uuid::Uuid;

mod common;

/// Asserts that a message with the expected key and payload is received.
async fn expect_message(
    rx: &mut Receiver<(String, Value)>,
    timeout_dur: Duration,
    expected_key: &str,
    expected_payload: &Value,
) -> Result<()> {
    let (key, payload) = timeout(timeout_dur, rx.recv())
        .await?
        .ok_or_else(|| eyre::eyre!("Channel closed waiting for key {}", expected_key))?;
    ensure!(
        key == expected_key,
        "expected key {}, got {}",
        expected_key,
        key
    );
    ensure!(
        &payload == expected_payload,
        "expected payload {:?}, got {:?}",
        expected_payload,
        payload
    );
    Ok(())
}

/// Tests that messages with duplicate IDs but the same key are deduplicated.
async fn case_duplicate_id_same_key(
    producer: &ProsodyProducer<JsonCodec>,
    topic: &Topic,
    rx: &mut Receiver<(String, Value)>,
    receive_timeout: Duration,
) -> Result<()> {
    let key = "dup-key";
    let event_id = "E";
    let first = Payload::from(json!({"id": event_id, "value": "first"}));
    let second = Payload::from(json!({"id": event_id, "value": "second"}));
    let eof = Payload::from(json!({"eof": true}));

    producer
        .send([], *topic, key, Uuid::new_v4().into(), first)
        .await?;
    producer
        .send([], *topic, key, Uuid::new_v4().into(), second)
        .await?;
    producer
        .send([], *topic, key, Uuid::new_v4().into(), eof)
        .await?;

    // The consumer skips the second, which repeats the event id. EOF proves
    // that it skipped it.
    expect_message(
        rx,
        receive_timeout,
        key,
        &json!({"id": event_id, "value": "first"}),
    )
    .await?;
    expect_message(rx, receive_timeout, key, &json!({"eof": true})).await?;
    Ok(())
}

/// Tests that messages with the same ID but different keys are not
/// deduplicated.
async fn case_same_id_different_keys(
    producer: &ProsodyProducer<JsonCodec>,
    topic: &Topic,
    rx: &mut Receiver<(String, Value)>,
    receive_timeout: Duration,
) -> Result<()> {
    let event_id = "E";
    let payload = Payload::from(json!({"id": event_id, "value": "payload"}));
    let keys = ["key-A", "key-B"];
    for &k in &keys {
        producer
            .send([], *topic, k, Uuid::new_v4().into(), payload.clone())
            .await?;
    }

    let mut seen = Vec::new();
    for _ in 0..2u8 {
        let (k, p) = timeout(receive_timeout, rx.recv())
            .await?
            .ok_or_else(|| eyre::eyre!("Expected message for case_same_id_different_keys"))?;
        seen.push((k, p));
    }
    for &k in &keys {
        ensure!(
            seen.iter()
                .any(|(key, pl)| key == k && pl == &json!({"id": event_id, "value": "payload"})),
            "missing message for key {}",
            k
        );
    }
    Ok(())
}

/// Tests that messages with different IDs but the same key are all delivered.
async fn case_distinct_ids_same_key(
    producer: &ProsodyProducer<JsonCodec>,
    topic: &Topic,
    rx: &mut Receiver<(String, Value)>,
    receive_timeout: Duration,
) -> Result<()> {
    let key = "same-key";
    let one = Payload::from(json!({"id": "e1", "value": "one"}));
    let two = Payload::from(json!({"id": "e2", "value": "two"}));

    producer
        .send([], *topic, key, Uuid::new_v4().into(), one)
        .await?;
    producer
        .send([], *topic, key, Uuid::new_v4().into(), two)
        .await?;

    expect_message(
        rx,
        receive_timeout,
        key,
        &json!({"id": "e1", "value": "one"}),
    )
    .await?;
    expect_message(
        rx,
        receive_timeout,
        key,
        &json!({"id": "e2", "value": "two"}),
    )
    .await?;
    Ok(())
}

/// Tests that a no-ID message does not clear dedup state.
/// Sending id=X, no-id, id=X delivers only the first two. The consumer skips
/// the third, because it already processed id X for the key.
async fn case_reset_after_none(
    producer: &ProsodyProducer<JsonCodec>,
    topic: &Topic,
    rx: &mut Receiver<(String, Value)>,
    receive_timeout: Duration,
) -> Result<()> {
    let key = "reset-key";
    let event_id = "X";
    let a = Payload::from(json!({"id": event_id, "value": "first"}));
    let none = Payload::from(json!({"value": "second"}));
    let b = Payload::from(json!({"id": event_id, "value": "third"}));
    let eof = Payload::from(json!({"eof": true}));

    producer
        .send([], *topic, key, Uuid::new_v4().into(), a)
        .await?;
    producer
        .send([], *topic, key, Uuid::new_v4().into(), none)
        .await?;
    producer
        .send([], *topic, key, Uuid::new_v4().into(), b)
        .await?;
    producer
        .send([], *topic, key, Uuid::new_v4().into(), eof)
        .await?;

    // First message delivered
    expect_message(
        rx,
        receive_timeout,
        key,
        &json!({"id": event_id, "value": "first"}),
    )
    .await?;
    // No-ID message delivered
    expect_message(rx, receive_timeout, key, &json!({"value": "second"})).await?;
    // Third message (same id=X) is deduplicated; EOF proves it was skipped
    expect_message(rx, receive_timeout, key, &json!({"eof": true})).await?;
    Ok(())
}

/// Tests that sending id1→id2→id1 on the same key deduplicates the third
/// message. The consumer remembers each processed id of a key, not only the
/// most recent one.
async fn case_return_to_original_id(
    producer: &ProsodyProducer<JsonCodec>,
    topic: &Topic,
    rx: &mut Receiver<(String, Value)>,
    receive_timeout: Duration,
) -> Result<()> {
    let key = "return-key";
    let id1 = "first_id";
    let id2 = "second_id";
    let m1 = Payload::from(json!({"id": id1, "value": "one"}));
    let m2 = Payload::from(json!({"id": id2, "value": "two"}));
    let m3 = Payload::from(json!({"id": id1, "value": "three"}));
    let eof = Payload::from(json!({"eof": true}));

    producer
        .send([], *topic, key, Uuid::new_v4().into(), m1)
        .await?;
    producer
        .send([], *topic, key, Uuid::new_v4().into(), m2)
        .await?;
    producer
        .send([], *topic, key, Uuid::new_v4().into(), m3)
        .await?;
    producer
        .send([], *topic, key, Uuid::new_v4().into(), eof)
        .await?;

    // First two delivered (distinct IDs)
    expect_message(
        rx,
        receive_timeout,
        key,
        &json!({"id": id1, "value": "one"}),
    )
    .await?;
    expect_message(
        rx,
        receive_timeout,
        key,
        &json!({"id": id2, "value": "two"}),
    )
    .await?;
    // Third (id1 again) is deduplicated; EOF proves it was skipped
    expect_message(rx, receive_timeout, key, &json!({"eof": true})).await?;
    Ok(())
}

/// Tests that a record without an event id takes the identity that its sender
/// gives. The consumer skips a second record with the same identity.
async fn case_repeated_record_id(
    producer: &ProsodyProducer<JsonCodec>,
    topic: &Topic,
    rx: &mut Receiver<(String, Value)>,
    receive_timeout: Duration,
) -> Result<()> {
    let key = "record-key";
    let id = RecordId::from(Uuid::new_v4());
    let first = Payload::from(json!({"value": "first"}));
    let again = Payload::from(json!({"value": "again"}));
    let eof = Payload::from(json!({"eof": true}));

    producer.send([], *topic, key, id.clone(), first).await?;
    producer.send([], *topic, key, id, again).await?;
    producer
        .send([], *topic, key, Uuid::new_v4().into(), eof)
        .await?;

    // The consumer skips the second, which repeats the record identity. EOF
    // proves that it skipped it.
    expect_message(rx, receive_timeout, key, &json!({"value": "first"})).await?;
    expect_message(rx, receive_timeout, key, &json!({"eof": true})).await?;
    Ok(())
}

/// Tests deduplication by record identity from the producer to a pipeline
/// consumer.
#[tokio::test]
async fn test_producer_deduplication() -> Result<()> {
    init_test_logging();

    let brokers = vec!["localhost:9094".to_owned()];
    let topic: Topic = Uuid::new_v4().to_string().as_str().into();
    let admin = ProsodyAdminClient::cached(&AdminConfiguration::new(brokers.clone())?)?;
    admin
        .create_topic(
            &TopicConfiguration::builder()
                .name(topic.to_string())
                .partition_count(1_u16)
                .replication_factor(1_u16)
                .build()?,
        )
        .await?;

    let telemetry = Telemetry::new();
    let producer = ProsodyProducer::<JsonCodec>::new(
        &ProducerConfiguration::builder()
            .bootstrap_servers(brokers.clone())
            .source_system("test-producer")
            .build()?,
        telemetry.sender(),
    )?;

    // The direct consumer has no dedup filter, so this test needs the
    // pipeline consumer.
    let consumer_config = ConsumerConfiguration::builder()
        .bootstrap_servers(brokers.clone())
        .group_id(Uuid::new_v4().to_string())
        .subscribed_topics(&[topic.to_string()])
        .commit_interval(Duration::from_secs(1))
        .stall_threshold(Duration::from_mins(1))
        .probe_port(None)
        .build()?;
    let (messages_tx, mut rx) = channel(16);
    let consumer_client = ProsodyConsumer::<JsonCodec>::pipeline_consumer(
        ConsumerSetup {
            consumer: &consumer_config,
            trigger_store: &common::create_cassandra_trigger_store_config(),
            common: &CommonConfiguration {
                scheduler: SchedulerConfigurationBuilder::default().build()?,
                timeout: TimeoutConfigurationBuilder::default().build()?,
                dedup: DeduplicationConfigurationBuilder::default().build()?,
                keyed_state: KeyedStateConfiguration::builder().build()?,
            },
        },
        PipelineMiddlewareConfiguration {
            retry: RetryConfigurationBuilder::default().build()?,
            monopolization: MonopolizationConfigurationBuilder::default().build()?,
            defer: DeferConfigurationBuilder::default().build()?,
        },
        telemetry,
        common::handler::FallibleTestHandler { messages_tx },
    )
    .await?;

    // Per-receive hang-guard: each case awaits a message that will arrive; the
    // bound only catches a genuine hang, so it is generous and load-insensitive.
    let receive_timeout = Duration::from_secs(30);

    // Capture result so consumer is always shut down, even on failure.
    // Dropping the consumer without shutdown causes a blocking hang in Drop.
    // The outer deadline bounds total runtime and stays above `receive_timeout`
    // so a single hung case surfaces its own granular error first.
    let overall_timeout = Duration::from_secs(90);
    let result = timeout(overall_timeout, async {
        case_duplicate_id_same_key(&producer, &topic, &mut rx, receive_timeout).await?;
        case_same_id_different_keys(&producer, &topic, &mut rx, receive_timeout).await?;
        case_distinct_ids_same_key(&producer, &topic, &mut rx, receive_timeout).await?;
        case_reset_after_none(&producer, &topic, &mut rx, receive_timeout).await?;
        case_return_to_original_id(&producer, &topic, &mut rx, receive_timeout).await?;
        case_repeated_record_id(&producer, &topic, &mut rx, receive_timeout).await?;
        Ok::<(), eyre::Report>(())
    })
    .await
    .map_err(|_| eyre::eyre!("test timed out after {overall_timeout:?}"))
    .and_then(|r| r);

    consumer_client.shutdown().await;
    admin.delete_topic(&topic).await?;
    result
}
