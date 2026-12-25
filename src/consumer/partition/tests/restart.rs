//! The poll loop replaces a partition that stopped, so it resumes in the same
//! process.
//!
//! The tests use the Kafka broker of `docker-compose.yaml`. The state manager
//! of each partition is in memory, and a gate decides each recovery.

use super::recover::{GUARD, Gate, GatedProvider, Stopped};
use super::*;
use crate::consumer::ProsodyConsumer;
use crate::consumer::config::startup::MaxUncommitted;
use crate::consumer::kafka_context::PartitionProviders;
use crate::consumer::middleware::CloneProvider;
use crate::consumer::wiring::runtime::{StartupServices, initialize_consumer};
use crate::kafka::base_config;
use crate::producer::transaction::Ownership;
use crate::state::fjall::OwnedPartitions;
use crate::test_util::TEST_RUNTIME;
use crate::test_util::kafka::{BOOTSTRAP, consumer, with_topic};
use crate::{JsonCodec, KafkaCluster};
use color_eyre::eyre::{Result, ensure};
use rdkafka::producer::{FutureProducer, FutureRecord};
use std::sync::atomic::Ordering;
use tokio::time::{interval, timeout};
use uuid::Uuid;

/// The assignment ends at the first or the last admission. Kafka already holds
/// both inputs. The replacement must replay the gap without repeating the
/// committed prefix.
#[test]
fn a_failed_partition_resumes_without_another_record() -> Result<()> {
    TEST_RUNTIME.block_on(async {
        for admission in [1, 2] {
            let name = format!("resume_{}", Uuid::new_v4());
            with_topic(&name, 1, async |topic| {
                let producer: FutureProducer = base_config(BOOTSTRAP, None).create()?;
                for _ in 0..2_usize {
                    let record = FutureRecord::to(topic).key("key").payload("{}");
                    producer
                        .send(record, GUARD)
                        .await
                        .map_err(|(error, _)| error)?;
                }
                let gate = Arc::new(Gate::default());
                gate.outcome.send_replace(Some(Ok(())));
                gate.ending.store(admission, Ordering::Release);
                let handler = TestHandler::new();
                let client = start_consumer(topic, handler.clone(), gate.clone()).await?;
                let result = wait_for_processed_offsets(&handler, 2, Duration::from_secs(30)).await;
                client.shutdown().await;
                result?;
                ensure!(*handler.processed_offsets.lock().await == [0, 1]);
                ensure!(gate.calls.load(Ordering::Acquire) == 2);
                Ok(())
            })
            .await?;
        }
        Ok(())
    })
}

/// Every assignment ends while the store is down, and the first restarts fail
/// too. When the store returns, each partition resumes in order in the same
/// process, and no event runs twice.
///
/// Falsify: keep a stopped manager, or restart a partition only once.
#[test]
fn partitions_that_fail_together_resume_when_the_store_returns() -> Result<()> {
    const PARTITIONS: u16 = 3;
    TEST_RUNTIME.block_on(async {
        let name = format!("resume_all_{}", Uuid::new_v4());
        with_topic(&name, PARTITIONS, async |topic| {
            let producer: FutureProducer = base_config(BOOTSTRAP, None).create()?;
            let send = async || {
                for partition in 0..PARTITIONS {
                    let record = FutureRecord::to(topic)
                        .partition(partition.into())
                        .key("key")
                        .payload("{}");
                    producer
                        .send(record, GUARD)
                        .await
                        .map_err(|(error, _)| error)?;
                }
                Ok::<_, color_eyre::Report>(())
            };
            let gate = Arc::new(Gate::default());
            gate.outcome.send_replace(Some(Ok(())));
            let handler = TestHandler::new();
            let client = start_consumer(topic, handler.clone(), gate.clone()).await?;
            let count = usize::from(PARTITIONS);
            let resumed = async {
                send().await?;
                wait_for_processed_offsets(&handler, count, Duration::from_secs(30)).await?;

                let before = gate.calls.load(Ordering::Acquire);
                gate.outcome.send_replace(Some(Err(Stopped)));
                for assignment in &*gate.assignments.lock() {
                    assignment.relinquish();
                }
                send().await?;
                // Two failed restarts of each.
                let mut ticks = interval(Duration::from_millis(50));
                let failed = async {
                    while gate.calls.load(Ordering::Acquire) < before + 2 * count {
                        ticks.tick().await;
                    }
                };
                timeout(Duration::from_secs(30), failed).await?;
                gate.outcome.send_replace(Some(Ok(())));
                wait_for_processed_offsets(&handler, 2 * count, Duration::from_secs(30)).await
            };
            let resumed = resumed.await;
            client.shutdown().await;
            resumed?;
            let processed = handler.processed_offsets.lock().await.clone();
            ensure!(
                processed == [0, 0, 0, 1, 1, 1],
                "the partitions processed {processed:?}"
            );
            Ok(())
        })
        .await
    })
}

/// Starts a consumer of `topic` whose partitions recover through `gate`.
async fn start_consumer(
    topic: &str,
    handler: TestHandler,
    gate: Arc<Gate>,
) -> Result<ProsodyConsumer<JsonCodec>> {
    let config = consumer()
        .group_id(topic)
        .subscribed_topics(&[topic.to_owned()])
        .probe_port(None)
        .build(&KafkaCluster::new(vec![BOOTSTRAP.to_owned()])?)?;
    let client = initialize_consumer::<_, _, _, JsonCodec, _>(
        &config,
        CloneProvider::new(handler),
        PartitionProviders {
            triggers: InMemoryTriggerStoreProvider::new(),
            state: GatedProvider {
                inner: memory_state_provider(CollectionDefRegistry::default()),
                gate,
            },
            strategy: Singles,
        },
        StartupServices {
            version: "1".into(),
            telemetry: &Telemetry::new(),
            heartbeats: HeartbeatRegistry::new(topic.to_owned(), GUARD),
            managers: Arc::default(),
            owned: OwnedPartitions::default(),
            scheduler: None,
            max_uncommitted: MaxUncommitted::without_scheduler(&config),
        },
        None,
    )
    .await?;
    Ok(client)
}
