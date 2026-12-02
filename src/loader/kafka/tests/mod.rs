use super::*;
use crate::codec::JsonCodec;
use crate::consumer::Keyed;
use crate::consumer::message::ConsumerRecord;
use crate::error::{ClassifyError, ErrorCategory};
use crate::heartbeat::HeartbeatRegistry;
use crate::producer::{ProducerConfiguration, ProsodyProducer};
use crate::telemetry::Telemetry;
use crate::test_util::TEST_RUNTIME;
use crate::test_util::kafka::{self, BOOTSTRAP, admin, create_topic, delete_topic};
use crate::tracing::init_test_logging;
use crate::{Offset, Partition, Topic};
use ahash::AHashMap;
use futures::future::join_all;
use quickcheck::{Arbitrary, Gen, QuickCheck, TestResult};
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::message::OwnedHeaders;
use rdkafka::producer::{FutureProducer, FutureRecord};
use slotmap::{DefaultKey, SlotMap};
use std::env;
use std::iter::once_with;
use std::sync::{Arc, OnceLock};
use std::thread;
use std::time::{Duration, Instant};
use tokio::task::{JoinHandle, spawn_blocking};
use tokio::time::timeout;

mod result_request;

/// Bounds each wait in the tests without a broker. A wait that reaches it is
/// a hang, not a slow pass.
const DEADLINE: Duration = Duration::from_secs(30);

fn test_topic(name: &str) -> String {
    format!("loader_test_{name}_{}", uuid::Uuid::new_v4())
}

/// Spins until `condition` holds. Returns `false` when it does not hold by
/// [`DEADLINE`].
fn eventually(condition: impl Fn() -> bool) -> bool {
    let deadline = Instant::now() + DEADLINE;
    while !condition() {
        if Instant::now() >= deadline {
            return false;
        }
        thread::yield_now();
    }
    true
}

fn loader_config() -> LoaderConfiguration {
    LoaderConfiguration {
        bootstrap_servers: vec![BOOTSTRAP.to_owned()],
        group_id: "prosody-test".to_owned(),
        rack: None,
        connections_max_idle: None,
        max_permits: 10,
        cache_size: 1, // Minimal size to stress test deadlock prevention and eviction
        poll_interval: Duration::from_millis(1),
        seek_timeout: Duration::from_secs(5),
        discard_threshold: 10,
        message_spans: SpanRelation::default(),
        responder: None,
    }
}

#[test]
fn consumer_capacity_provisions_one_resolve_batch_per_event() {
    assert_eq!(loader_capacity(64), 64 * RESOLVE_FANOUT);
}

#[tokio::test]
async fn try_load_reports_transient_capacity_exhaustion() -> color_eyre::Result<()> {
    let config = LoaderConfiguration {
        max_permits: 0,
        ..loader_config()
    };
    let loader = KafkaLoader::<JsonCodec>::new(config, &HeartbeatRegistry::test())?;

    let error = timeout(
        Duration::from_millis(100),
        loader.try_load_message(Topic::from("orders"), 0, 1),
    )
    .await
    .map_err(|_| color_eyre::eyre::eyre!("non-waiting load waited for capacity"))?
    .err()
    .ok_or_else(|| color_eyre::eyre::eyre!("load must fail without capacity"))?;
    assert!(matches!(error, KafkaLoaderError::CapacityExhausted));
    assert_eq!(error.classify_error(), ErrorCategory::Transient);
    Ok(())
}

/// A loader holds at most the permits of the largest `max_uncommitted`,
/// whatever its configuration asks for.
#[test]
fn a_loader_holds_at_most_the_largest_permit_count() -> color_eyre::Result<()> {
    for max_permits in [0, 1, MAX_PERMITS, MAX_PERMITS + 1, Semaphore::MAX_PERMITS] {
        let config = LoaderConfiguration {
            max_permits,
            ..loader_config()
        };
        let loader = KafkaLoader::<JsonCodec>::new(config, &HeartbeatRegistry::test())?;
        assert_eq!(
            loader.semaphore.available_permits(),
            max_permits.min(MAX_PERMITS)
        );
    }
    Ok(())
}

fn producer() -> color_eyre::Result<FutureProducer> {
    let producer: FutureProducer = base_config(BOOTSTRAP, None).create()?;
    Ok(producer)
}

async fn with_topic(
    name: &str,
    body: impl AsyncFn(&str) -> color_eyre::Result<()>,
) -> color_eyre::Result<()> {
    with_partitioned_topic(name, 1, body).await
}

async fn with_partitioned_topic(
    name: &str,
    partitions: u16,
    body: impl AsyncFn(&str) -> color_eyre::Result<()>,
) -> color_eyre::Result<()> {
    kafka::with_topic(&test_topic(name), partitions, body).await
}

async fn produce_messages_to_partition(
    topic: &str,
    partition: Partition,
    count: usize,
) -> color_eyre::Result<Vec<i64>> {
    let producer = producer()?;
    produce_messages(&producer, topic, partition, count).await
}

async fn produce_messages(
    producer: &FutureProducer,
    topic: &str,
    partition: Partition,
    count: usize,
) -> color_eyre::Result<Vec<i64>> {
    join_all((0..count).map(|i| async move {
        let payload = format!(r#"{{"test_id":{i},"data":"message-{i}"}}"#);
        let key = format!("key-{i}");
        producer
            .send(
                FutureRecord::to(topic)
                    .partition(partition)
                    .key(&key)
                    .payload(&payload)
                    .headers(OwnedHeaders::new()),
                Duration::from_secs(5),
            )
            .await
            .map(|delivery| delivery.offset)
            .map_err(|(error, _)| error.into())
    }))
    .await
    .into_iter()
    .collect()
}

/// Deletes records across multiple partitions in a single admin call, then
/// waits for each partition's LSO to reach the requested level.
///
/// `deletions` is a slice of `(partition, offset)` pairs.
async fn delete_records_multi(
    topic: &Topic,
    deletions: &[(Partition, Offset)],
) -> color_eyre::Result<()> {
    let admin = admin()?;
    admin
        .delete_records(deletions.iter().map(|&(p, o)| (*topic, p, o)))
        .await?;
    let consumer = watermark_consumer()?;
    join_all(deletions.iter().map(|&(partition, offset)| {
        wait_for_lso(Arc::clone(&consumer), topic.to_string(), partition, offset)
    }))
    .await
    .into_iter()
    .collect::<color_eyre::Result<Vec<()>>>()?;
    Ok(())
}

fn watermark_consumer() -> color_eyre::Result<Arc<BaseConsumer>> {
    Ok(Arc::new(
        base_config(BOOTSTRAP, None)
            .set("group.id", "prosody-test-setup")
            .create()?,
    ))
}

/// Polls until the low watermark reaches `expected_lso`.
///
/// Each fetch has a 500 ms bound. Concurrent partition waits share one client.
async fn wait_for_lso(
    consumer: Arc<BaseConsumer>,
    topic: String,
    partition: Partition,
    expected_lso: Offset,
) -> color_eyre::Result<()> {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let lso = spawn_blocking({
            let topic = topic.clone();
            let consumer = Arc::clone(&consumer);
            move || {
                consumer
                    .fetch_watermarks(&topic, partition, Duration::from_millis(500))
                    .map(|(low, _high)| low)
            }
        })
        .await?;

        if let Ok(lso) = lso
            && lso >= expected_lso
        {
            return Ok(());
        }

        if Instant::now() >= deadline {
            color_eyre::eyre::bail!(
                "LSO for {topic}/{partition} did not reach {expected_lso} within 15s"
            );
        }
    }
}

mod interleaved;
mod lifecycle;
/// Test: Request offset that was deleted before the request
/// Expected: Should detect deleted offset via lazy validation
mod loading;
mod poll;
mod prune;
mod rack;
mod seek_decision;
/// Unit tests proving `create_load_span` wires the "load" span to the
/// producer-propagated context exactly as [`related_span!`] dictates, for
/// both `SpanRelation` modes. No Kafka required.
mod span_wiring;
