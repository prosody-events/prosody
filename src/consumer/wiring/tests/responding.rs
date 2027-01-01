//! Responding consumer wiring from termination through shutdown.

use super::{
    Event, EventLog, RecordingDirectory, common_config, consumer_config, peer_config,
    pipeline_config, recording_memory_deps,
};
use crate::JsonCodec;
use crate::codec::UnitCodec;
use crate::consumer::middleware::LeafHandler;
use crate::consumer::middleware::tests::test_support::ScriptedHandler;
use crate::consumer::wiring::memory_deps;
use crate::consumer::{ConsumerSetup, ProsodyConsumer, Responding, TypedConsumerSetup};
use crate::high_level::config::TriggerStoreConfiguration;
use crate::high_level::{ClientHandler, Codecs};
use crate::peer::Router;
use crate::peer::runtime::prepare_router;
use crate::subsystem::SubsystemName;
use crate::telemetry::Telemetry;
use crate::{Query, QueryContext};
use color_eyre::Result;
use color_eyre::eyre::ensure;
use parking_lot::Mutex;
use std::future::ready;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;

const SUBSYSTEM: &str = "billing";

impl ClientHandler for ScriptedHandler {
    type Codecs = Codecs<JsonCodec, UnitCodec>;

    fn on_query(
        &self,
        _: QueryContext,
        _: Query<Self::Payload>,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send {
        ready(Ok(()))
    }
}

/// One pipeline test proves the shared constructor path.
#[tokio::test(flavor = "multi_thread")]
async fn an_explicit_response_subsystem_needs_no_keyed_state_subsystem() -> Result<()> {
    let log: EventLog = Arc::new(Mutex::new(Vec::new()));
    let directory = RecordingDirectory::new(Arc::clone(&log), false);
    let consumer_config = consumer_config("responding-wiring-start")?;
    let peer = peer_config(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))?;
    let common = common_config(None)?;
    let trigger_store = TriggerStoreConfiguration::InMemory;
    let setup = ConsumerSetup {
        consumer: &consumer_config,
        trigger_store: &trigger_store,
        common: &common,
    };
    let memory = memory_deps(&setup);
    let deps = recording_memory_deps(&memory, directory);
    let typed = TypedConsumerSetup {
        consumer: &consumer_config,
        common: &common,
        deps,
        producer: None,
    };
    let router = prepare_router(&peer, typed.deps.backend().as_ref()).await?;
    let consumer = ProsodyConsumer::<JsonCodec>::pipeline_consumer_with_policy::<_, _, _>(
        typed,
        pipeline_config()?,
        Telemetry::new(),
        LeafHandler::new(ScriptedHandler::success()),
        Responding::new(&router, SubsystemName::try_new(SUBSYSTEM)?),
    )
    .await?;
    let outcome: Result<()> = async {
        ensure!(
            log.lock()
                .iter()
                .any(|event| matches!(event, Event::Registered { .. })),
            "startup did not register the peer"
        );
        Ok(())
    }
    .await;
    consumer.shutdown().await;
    router.shutdown().await?;
    outcome
}
