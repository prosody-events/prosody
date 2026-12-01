//! The stop of the Kafka loader that reader dependencies share.

use crate::heartbeat::HeartbeatRegistry;
use crate::loader::{KafkaLoader, KafkaLoaderError, MessageLoader};
use crate::state::memory::{MemoryCells, MemoryDescriptorIdentityStore, MemoryPublicationStore};
use crate::state_reader::backend::ReaderComponents;
use crate::state_reader::cache::ReaderCache;
use crate::state_reader::{ReaderBackend, StateReaderClient, StateReaderDependencies};
use crate::test_util::kafka::loader_config;
use crate::{JsonCodec, Topic};
use color_eyre::Result;
use color_eyre::eyre::ensure;
use futures::FutureExt;

/// A shutdown through one client stops the Kafka loader for every client that
/// shares the dependencies. The test keeps its own loader handle, so only the
/// shutdown can end the poll thread.
#[tokio::test]
async fn a_client_shutdown_stops_the_shared_loader() -> Result<()> {
    let loader = KafkaLoader::<JsonCodec>::new(loader_config(), &HeartbeatRegistry::test())?;
    let deps: StateReaderDependencies<JsonCodec, _> = StateReaderDependencies::from_parts(
        ReaderComponents::new(
            MemoryCells::new(),
            MemoryPublicationStore::new(),
            MemoryDescriptorIdentityStore::new(),
            loader.clone(),
        ),
        ReaderCache::with_budget(1 << 20),
    );
    let stopping = StateReaderClient::new(deps.clone());
    let sharing = StateReaderClient::new(deps);

    stopping.shutdown().await;

    // A stopped loader refuses a load before it waits. A live one waits for
    // a broker that the test does not run.
    let deps = sharing.deps();
    let load = deps
        .backend()
        .loader()
        .load_message(Topic::from("orders"), 0, 0);
    ensure!(
        matches!(
            load.now_or_never(),
            Some(Err(KafkaLoaderError::LoaderShutdown))
        ),
        "a client that shares the dependencies can still load"
    );
    Ok(())
}
