//! What a consumer does with the Kafka loader that it owns.
//!
//! Each test keeps its own loader handle, so only an explicit stop can end the
//! poll thread. The loader needs no broker to start and stop.

use super::{EventLog, consumer_config, start};
use crate::consumer::ConsumerError;
use crate::consumer::decode::IgnoreRequests;
use crate::consumer::wiring::own_loader;
use crate::heartbeat::HeartbeatRegistry;
use crate::loader::{KafkaLoader, KafkaLoaderError, MessageLoader};
use crate::{JsonCodec, Topic};
use color_eyre::Result;
use color_eyre::eyre::ensure;
use futures::FutureExt;
use parking_lot::Mutex;
use std::sync::Arc;

/// A failed build stops the loader at once.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_build_stops_the_loader() -> Result<()> {
    let config = consumer_config("loader-failed-build")?;
    let heartbeats = HeartbeatRegistry::new(config.group_id.clone(), config.stall_threshold);
    let loader = KafkaLoader::<JsonCodec>::for_consumer(&config, None, &heartbeats)?;
    let handle = loader.clone();
    let failure = ConsumerError::MockCluster {
        message: "scripted build failure".to_owned(),
    };

    let built = own_loader(Err(failure), loader).await;

    ensure!(
        matches!(built, Err(ConsumerError::MockCluster { .. })),
        "the build failure did not reach the caller"
    );
    ensure!(stopped(&handle), "the failed build left the loader running");
    Ok(())
}

/// The teardown of a built consumer stops the loader that it owns.
#[tokio::test(flavor = "multi_thread")]
async fn a_consumer_shutdown_stops_the_loader_that_it_owns() -> Result<()> {
    let config = consumer_config("loader-teardown")?;
    let heartbeats = HeartbeatRegistry::new(config.group_id.clone(), config.stall_threshold);
    let loader = KafkaLoader::<JsonCodec>::for_consumer(&config, None, &heartbeats)?;
    let handle = loader.clone();
    let log: EventLog = Arc::new(Mutex::new(Vec::new()));
    let consumer = start(&config, Arc::default(), heartbeats, log, IgnoreRequests).await?;

    own_loader(Ok(consumer), loader).await?.shutdown().await;

    ensure!(
        stopped(&handle),
        "the consumer shutdown left the loader running"
    );
    Ok(())
}

/// Whether the poll thread of `handle` has ended. A stopped loader refuses a
/// load before it waits. A live one waits for a broker that the test does not
/// run.
fn stopped(handle: &KafkaLoader<JsonCodec>) -> bool {
    let load = handle.load_message(Topic::from("orders"), 0, 0);
    matches!(
        load.now_or_never(),
        Some(Err(KafkaLoaderError::LoaderShutdown))
    )
}
