//! Scaffolding for the peer lifecycle tests: a recording directory, a
//! recording handler provider, and one `initialize_consumer` runner.

use super::runtime::{StartupServices, initialize_consumer};
use super::state::{KeyedStateInputs, memory_state_provider};
use crate::cassandra::Ttl;
use crate::consumer::event_context::EventContext;
use crate::consumer::handler::{DemandType, EventHandler, HandlerProvider, Uncommitted};
use crate::consumer::kafka_context::{Handlers, PartitionProviders};
use crate::consumer::message::{ConsumerRecord, UncommittedMessage};
use crate::consumer::middleware::CloneProvider;
use crate::consumer::middleware::deduplication::{
    DEFAULT_IDEMPOTENCE_VERSION, DeduplicationConfiguration, MemoryDeduplicationStoreProvider,
};
use crate::consumer::middleware::defer::DeferConfiguration;
use crate::consumer::middleware::monopolization::MonopolizationConfiguration;
use crate::consumer::middleware::retry::RetryConfiguration;
use crate::consumer::middleware::scheduler::SchedulerConfiguration;
use crate::consumer::middleware::tests::test_support::SilentHandler;
use crate::consumer::middleware::timeout::TimeoutConfiguration;
use crate::consumer::partition::Singles;
use crate::consumer::partition::{PartitionConfiguration, PartitionManager};
use crate::consumer::startup::MaxUncommitted;
use crate::consumer::storage::{ComponentsOf, ConsumerStorageBackend, ConsumerStorageInputs};
use crate::consumer::{
    CommonConfiguration, ConsumerConfiguration, ConsumerError, Managers, PeerInitError,
    PipelineMiddlewareConfiguration, ProsodyConsumer,
};
use crate::heartbeat::HeartbeatRegistry;
use crate::loader::MemoryLoader;
use crate::otel::SpanRelation;
use crate::peer::PeerBackend;
use crate::peer::router::PeerId;
use crate::peer::router::directory::tests::support::TestDirectory;
use crate::peer::router::directory::{PeerDirectory, PeerRegistration, RegistrationTtl};
use crate::peer::router::runtime::PreparedPeerRuntime;
use crate::peer::runtime::prepare_network;
use crate::state::config::KeyedStateConfiguration;
use crate::state::memory::{MemoryCells, MemoryDescriptorIdentityStore};
use crate::state::publisher::Routes;
use crate::state_reader::{MemoryReaderBackend, ReaderBackend, StateReaderDependencies};
use crate::subsystem::SubsystemName;
use crate::telemetry::Telemetry;
use crate::timers::UncommittedTimer;
use crate::timers::duration::CompactDuration;
use crate::timers::store::memory::InMemoryTriggerStoreProvider;
use crate::{JsonCodec, Partition, PeerConfiguration, Topic};
use color_eyre::Result;
use crossbeam_utils::CachePadded;
use futures::stream::pending;
use parking_lot::Mutex;
use serde_json::Value;
use std::array::from_fn;
use std::future::Future;
use std::marker::PhantomData;
use std::net::{SocketAddr, TcpListener};
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::time::Duration;
use thiserror::Error;
use tokio::sync::Semaphore;

mod lifecycle;
mod rack;
mod responding;
mod selection;
mod startup;

const TOPIC: &str = "peer-lifecycle";

/// The topic of the manager [`retain_manager`] leaves in the shared map. No
/// rebalance names it, so only the shutdown sweep can end it.
const RETAINED_TOPIC: &str = "peer-lifecycle-retained";

/// The partition of that manager.
const RETAINED_PARTITION: Partition = 0;

type EventLog = Arc<Mutex<Vec<Event>>>;

#[derive(Clone, Debug, Eq, PartialEq)]
enum Event {
    Registered {
        address: SocketAddr,
        address_held: bool,
    },
    RegisterFailed {
        address: SocketAddr,
        address_held: bool,
    },
    Deregistered,
    ProviderDropped,
    ManagerSwept,
}

#[derive(Clone)]
struct RecordingDirectory {
    log: EventLog,
    inner: TestDirectory,
    fail_register: bool,
}

#[derive(Clone)]
struct RecordingBackend {
    directory: RecordingDirectory,
}

#[derive(Clone)]
struct RecordingMemoryBackend {
    inner: Arc<MemoryReaderBackend<JsonCodec>>,
    directory: RecordingDirectory,
}

struct RecordingProvider {
    inner: CloneProvider<SilentHandler>,
    log: EventLog,
}

/// The handler of the retained partition manager. It records the one moment
/// the shutdown sweep ends that manager.
#[derive(Clone)]
struct SweptHandler {
    log: EventLog,
}

impl RecordingDirectory {
    fn new(log: EventLog, fail_register: bool) -> Self {
        Self {
            log,
            inner: TestDirectory::new(NonZeroUsize::MIN, RegistrationTtl::DEFAULT),
            fail_register,
        }
    }
}

impl PeerDirectory for RecordingDirectory {
    type Error = RecordingError;

    fn ttl(&self) -> RegistrationTtl {
        self.inner.ttl()
    }

    async fn register(&self, registration: &PeerRegistration) -> Result<(), Self::Error> {
        match self.inner.register(registration).await {
            Ok(()) => {}
            Err(error) => match error {},
        }
        let address = registration
            .direct
            .endpoint()
            .uri()
            .authority()
            .ok_or(RecordingError)?
            .as_str()
            .parse()
            .map_err(|_| RecordingError)?;
        let address_held = TcpListener::bind(address).is_err();
        let event = if self.fail_register {
            Event::RegisterFailed {
                address,
                address_held,
            }
        } else {
            Event::Registered {
                address,
                address_held,
            }
        };
        self.log.lock().push(event);
        if self.fail_register {
            Err(RecordingError)
        } else {
            Ok(())
        }
    }

    async fn read(&self, peer: PeerId) -> Result<Option<PeerRegistration>, Self::Error> {
        match self.inner.read(peer).await {
            Ok(registration) => Ok(registration),
            Err(error) => match error {},
        }
    }

    async fn deregister(&self, registration: &PeerRegistration) -> Result<(), Self::Error> {
        match self.inner.deregister(registration).await {
            Ok(()) => {}
            Err(error) => match error {},
        }
        self.log.lock().push(Event::Deregistered);
        Ok(())
    }
}

impl PeerBackend for RecordingBackend {
    type Runtime = PreparedPeerRuntime<RecordingDirectory>;

    async fn prepare(&self, config: &PeerConfiguration) -> Result<Self::Runtime, ConsumerError> {
        let parts = config.parts().map_err(PeerInitError::from)?;
        prepare_network(parts, self.directory.clone()).await
    }
}

impl ReaderBackend<JsonCodec> for RecordingMemoryBackend {
    type Cells = <MemoryReaderBackend<JsonCodec> as ReaderBackend<JsonCodec>>::Cells;
    type Identities = <MemoryReaderBackend<JsonCodec> as ReaderBackend<JsonCodec>>::Identities;
    type Loader = <MemoryReaderBackend<JsonCodec> as ReaderBackend<JsonCodec>>::Loader;
    type Publications = <MemoryReaderBackend<JsonCodec> as ReaderBackend<JsonCodec>>::Publications;

    fn cells(&self) -> &Self::Cells {
        self.inner.cells()
    }

    fn publications(&self) -> &Self::Publications {
        self.inner.publications()
    }

    fn identities(&self) -> &Self::Identities {
        self.inner.identities()
    }

    fn loader(&self) -> &Self::Loader {
        self.inner.loader()
    }
}

impl ConsumerStorageBackend<JsonCodec> for RecordingMemoryBackend {
    type Dedup = <MemoryReaderBackend<JsonCodec> as ConsumerStorageBackend<JsonCodec>>::Dedup;
    type EventLoader =
        <MemoryReaderBackend<JsonCodec> as ConsumerStorageBackend<JsonCodec>>::EventLoader;
    type Messages = <MemoryReaderBackend<JsonCodec> as ConsumerStorageBackend<JsonCodec>>::Messages;
    type State = <MemoryReaderBackend<JsonCodec> as ConsumerStorageBackend<JsonCodec>>::State;
    type Timers = <MemoryReaderBackend<JsonCodec> as ConsumerStorageBackend<JsonCodec>>::Timers;
    type Trigger = <MemoryReaderBackend<JsonCodec> as ConsumerStorageBackend<JsonCodec>>::Trigger;

    fn build_consumer_components(
        &self,
        inputs: ConsumerStorageInputs,
        keyed_state: &KeyedStateInputs,
    ) -> impl Future<Output = Result<ComponentsOf<JsonCodec, Self>, ConsumerError>> + Send {
        self.inner.build_consumer_components(inputs, keyed_state)
    }

    fn defer_providers(
        &self,
        cache_size: usize,
        timer_spans: SpanRelation,
    ) -> impl Future<Output = Result<(Self::Messages, Self::Timers), ConsumerError>> + Send {
        self.inner.defer_providers(cache_size, timer_spans)
    }
}

impl PeerBackend for RecordingMemoryBackend {
    type Runtime = PreparedPeerRuntime<RecordingDirectory>;

    async fn prepare(&self, config: &PeerConfiguration) -> Result<Self::Runtime, ConsumerError> {
        let parts = config.parts().map_err(PeerInitError::from)?;
        prepare_network(parts, self.directory.clone()).await
    }
}

impl RecordingProvider {
    fn new(log: EventLog) -> Self {
        Self {
            inner: CloneProvider::new(SilentHandler),
            log,
        }
    }
}

impl HandlerProvider for RecordingProvider {
    type Handler = SilentHandler;

    fn handler_for_partition(&self, topic: Topic, partition: Partition) -> Self::Handler {
        self.inner.handler_for_partition(topic, partition)
    }
}

impl Drop for RecordingProvider {
    fn drop(&mut self) {
        self.log.lock().push(Event::ProviderDropped);
    }
}

impl EventHandler for SweptHandler {
    type Payload = Value;

    async fn on_message<C>(
        &self,
        _context: C,
        message: UncommittedMessage<Value>,
        _demand_type: DemandType,
    ) where
        C: EventContext<Payload = Self::Payload>,
    {
        let (_, uncommitted) = message.into_inner();
        uncommitted.commit().await;
    }

    async fn on_excise<C>(
        &self,
        _context: C,
        message: UncommittedMessage<()>,
        _demand_type: DemandType,
    ) where
        C: EventContext<Payload = Self::Payload>,
    {
        message.commit().await;
    }

    async fn on_timer<C, T>(&self, _context: C, timer: T, _demand_type: DemandType)
    where
        C: EventContext<Payload = Self::Payload>,
        T: UncommittedTimer,
    {
        timer.commit().await;
    }

    async fn shutdown(self) {
        self.log.lock().push(Event::ManagerSwept);
    }
}

/// Leaves one partition manager in the shared map that no rebalance will
/// remove, so the shutdown sweep has something to shut down.
///
/// Its handler records the end of its task, which is what makes the sweep's
/// position in the shutdown order observable.
async fn retain_manager(
    config: &ConsumerConfiguration,
    managers: &Managers,
    log: EventLog,
) -> Result<()> {
    let keyed_state = KeyedStateInputs::new(
        KeyedStateConfiguration::builder().build()?,
        config,
        DEFAULT_IDEMPOTENCE_VERSION,
        Ttl::MIN,
    )?;
    let triggers = InMemoryTriggerStoreProvider::new();
    let partition_config = PartitionConfiguration {
        group_id: Arc::from(config.group_id.as_str()),
        max_uncommitted: 1,
        allowed_events: None,
        shutdown_timeout: Duration::from_secs(1),
        stall_threshold: config.stall_threshold,
        watermark_version: Arc::new(CachePadded::new(AtomicUsize::new(0))),
        version: keyed_state.version.clone(),
        state_provider: memory_state_provider::<JsonCodec, _>(
            &keyed_state,
            MemoryDeduplicationStoreProvider::new(),
            MemoryCells::new(),
            MemoryDescriptorIdentityStore::new(),
            MemoryLoader::new(),
            Routes::Unpublished,
            &triggers,
        )
        .await?,
        trigger_provider: triggers,
        timer_slab_size: CompactDuration::new(30),
        timer_semaphores: Arc::new(from_fn(|_| Arc::new(Semaphore::new(1)))),
        telemetry_sender: Telemetry::new().sender(),
        timer_spans: SpanRelation::default(),
        strategy: Singles,
        _payload: PhantomData,
    };
    let topic = Topic::from(RETAINED_TOPIC);
    let manager = PartitionManager::new(
        partition_config,
        SweptHandler { log },
        None,
        topic,
        RETAINED_PARTITION,
        pending::<ConsumerRecord<Value>>(),
    );
    managers
        .write()
        .insert((topic, RETAINED_PARTITION), manager);
    Ok(())
}

fn peer_config(bind: SocketAddr) -> Result<PeerConfiguration> {
    Ok(PeerConfiguration::builder().bind_address(bind).build()?)
}

fn pipeline_config() -> Result<PipelineMiddlewareConfiguration> {
    Ok(PipelineMiddlewareConfiguration {
        retry: RetryConfiguration::builder().build()?,
        monopolization: MonopolizationConfiguration::builder().build()?,
        defer: DeferConfiguration::builder().build()?,
    })
}

fn consumer_config(group: &str) -> Result<ConsumerConfiguration> {
    Ok(ConsumerConfiguration::builder()
        .bootstrap_servers(vec!["unused-in-mock-mode:9092".to_owned()])
        .group_id(group)
        .subscribed_topics(vec![TOPIC.to_owned()])
        .mock(true)
        .probe_port(None)
        .build()?)
}

fn common_config(subsystem: Option<SubsystemName>) -> Result<CommonConfiguration> {
    let keyed_state = KeyedStateConfiguration::builder()
        .subsystem(subsystem)
        .build()?;
    Ok(CommonConfiguration {
        scheduler: SchedulerConfiguration::builder().build()?,
        timeout: TimeoutConfiguration::builder().build()?,
        dedup: DeduplicationConfiguration::builder().build()?,
        keyed_state,
    })
}

fn recording_memory_deps(
    deps: &StateReaderDependencies<JsonCodec, MemoryReaderBackend<JsonCodec>>,
    directory: RecordingDirectory,
) -> StateReaderDependencies<JsonCodec, RecordingMemoryBackend> {
    let backend = RecordingMemoryBackend {
        inner: Arc::clone(deps.backend()),
        directory,
    };
    StateReaderDependencies::from_parts(backend, deps.cache().clone())
}

async fn start(
    config: &ConsumerConfiguration,
    managers: Arc<Managers>,
    heartbeats: HeartbeatRegistry,
    log: EventLog,
) -> Result<ProsodyConsumer<JsonCodec>, ConsumerError> {
    let telemetry = Telemetry::new();
    let keyed_state = KeyedStateInputs::new(
        KeyedStateConfiguration::builder().build()?,
        config,
        DEFAULT_IDEMPOTENCE_VERSION,
        Ttl::MIN,
    )?;
    let triggers = InMemoryTriggerStoreProvider::new();
    let state = memory_state_provider::<JsonCodec, _>(
        &keyed_state,
        MemoryDeduplicationStoreProvider::new(),
        MemoryCells::new(),
        MemoryDescriptorIdentityStore::new(),
        MemoryLoader::new(),
        Routes::Unpublished,
        &triggers,
    )
    .await?;
    Box::pin(initialize_consumer::<_, _, _, JsonCodec, _>(
        config,
        Handlers::without_queue(RecordingProvider::new(log)),
        PartitionProviders {
            triggers,
            state,
            strategy: Singles,
        },
        StartupServices {
            version: keyed_state.version.clone(),
            telemetry: &telemetry,
            heartbeats,
            managers,
            owned: keyed_state.owned.clone(),
            scheduler: None,
            max_uncommitted: MaxUncommitted::without_scheduler(config),
        },
        None,
    ))
    .await
}

#[derive(Debug, Error)]
#[error("scripted registration failure")]
struct RecordingError;
