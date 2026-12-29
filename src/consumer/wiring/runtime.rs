//! Runtime startup and assembly: builds the Kafka client, subscribes, starts
//! the poll loop, and hands back a running consumer.

use crate::consumer::config::ConsumerConfiguration;
use crate::consumer::config::startup::{self, MaxUncommitted};
use crate::consumer::error::ConsumerError;
use crate::consumer::handler::{EventHandler, HandlerProvider};
use crate::consumer::kafka_context::{
    Context, ContextHandles, MakeManager, PartitionProviders, new_context,
};
use crate::consumer::middleware::scheduler::SchedulerConfiguration;
use crate::consumer::partition::Strategy;
use crate::consumer::poll::poll;
use crate::consumer::probes::ProbeServer;
use crate::consumer::source::Reader;
use crate::consumer::sweep::drain_managers;
use crate::consumer::{Managers, ProsodyConsumer, RuntimeState, WatermarkVersion};
use crate::heartbeat::HeartbeatRegistry;
use crate::kafka::base_config;
use crate::loader::MessageLoader;
use crate::state::fjall::OwnedPartitions;
use crate::state::manager::{PartitionStateManager, PartitionStateProvider};
use crate::state::session::EventSession;
use crate::subsystem::SubsystemName;
use crate::telemetry::Telemetry;
use crate::timers::store::TriggerStoreProvider;
use crate::{Codec, EventIdentity, EventType};
use parking_lot::Mutex;
use rdkafka::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use std::marker::PhantomData;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;
use tokio::sync::watch;
use tokio::task::spawn_blocking;
use validator::Validate;
use whoami::hostname;

/// How long librdkafka postpones the next fetch of a partition whose queue is
/// full. A read of the partition does not end this delay early, so the value is
/// short. A fetch request in flight can delay the partition longer. See
/// [`fetch_wait`](ConsumerConfiguration::fetch_wait).
const FETCH_QUEUE_BACKOFF: Duration = Duration::from_millis(1);

/// Everything startup needs beyond the consumer configuration and the two
/// per-partition providers.
pub(in crate::consumer) struct StartupServices<'a> {
    /// Idempotence version stamped into the partition configuration.
    pub(in crate::consumer) version: Arc<str>,
    /// Telemetry the partitions and middleware publish through.
    pub(in crate::consumer) telemetry: &'a Telemetry,
    /// Stall-detection registry, shared with the probe server.
    pub(in crate::consumer) heartbeats: HeartbeatRegistry,
    /// The partition managers shared by startup, health, and shutdown.
    pub(in crate::consumer) managers: Arc<Managers>,
    /// The partition count that divides the local cache's memtable budget.
    pub(in crate::consumer) owned: OwnedPartitions,
    /// The scheduler settings for the start log, or `None` in direct mode,
    /// which has none.
    pub(in crate::consumer) scheduler: Option<&'a SchedulerConfiguration>,
    /// The resolved `max_uncommitted`.
    pub(in crate::consumer) max_uncommitted: MaxUncommitted,
}

/// Initializes a Prosody consumer with a trigger store provider, wiring the
/// partition machinery to a Kafka consumer and starting its background poll
/// loop. The provider creates per-partition stores with independent caches.
///
/// `responder` is the subsystem the consumer answers result requests for.
///
/// Fails if the configuration is invalid, the probe server can't be started
/// (if enabled), the consumer context can't be created, the hostname can't be
/// retrieved for the client ID, the Kafka consumer can't be created with the
/// provided configuration, or topic subscription fails.
pub(in crate::consumer) async fn initialize_consumer<T, P, SP, C, D>(
    consumer_config: &ConsumerConfiguration,
    handler_provider: T,
    providers: PartitionProviders<P, SP, D>,
    services: StartupServices<'_>,
    responder: Option<SubsystemName>,
) -> Result<ProsodyConsumer<C>, ConsumerError>
where
    T: HandlerProvider,
    T::Handler: EventHandler<Payload = C::Payload>,
    D: Strategy<T::Handler>,
    P: TriggerStoreProvider,
    SP: PartitionStateProvider<P::Store>,
    <SP::Manager as PartitionStateManager>::Session:
        EventSession<Loader: MessageLoader<Payload = C::Payload>>,
    C: Codec,
    C::Payload: EventType + Clone + EventIdentity,
{
    consumer_config.validate()?;
    let StartupServices {
        version,
        telemetry,
        heartbeats,
        managers,
        owned,
        scheduler,
        max_uncommitted,
    } = services;
    startup::log_start(consumer_config, scheduler, max_uncommitted);

    let watermark_version: Arc<WatermarkVersion> = Arc::default();
    let shutdown: Arc<AtomicBool> = Arc::default();
    let (assignment_tx, assignment) = watch::channel(0u32);

    // Every fallible step runs before the poll loop starts. A blocking task
    // cannot be aborted, so dropping its handle on an error path would detach
    // an unreachable thread that holds the Kafka client forever. The probe
    // server binds first: a misconfigured port fails in microseconds, ahead of
    // the client's network round trips, and no consumer exists yet to release.
    let probe_server = consumer_config
        .probe_port
        .filter(|_| !consumer_config.kafka.is_mock())
        .map(|port| ProbeServer::new(port, managers.clone(), heartbeats.clone()))
        .transpose()?;

    let max_uncommitted = max_uncommitted.get();
    let reader = Reader::<C>::new(max_uncommitted, responder, consumer_config.message_spans);
    let started = start_client(
        consumer_config,
        handler_provider,
        providers,
        reader,
        watermark_version.clone(),
        ContextHandles {
            managers: managers.clone(),
            assignment_tx,
            owned,
            telemetry: telemetry.sender(),
            max_uncommitted,
        },
        version,
    )
    .await;

    // The failure arm for every step after the probe bound: the partition
    // managers are swept and the probe port freed.
    //
    // Both arms below sweep retained managers. After a normal revoke, the map
    // is empty and the sweep does nothing.
    let consumer = match started {
        Ok(consumer) => consumer,
        Err(error) => {
            drain_managers(&managers).await;
            return Err(release_probe(probe_server, error).await);
        }
    };

    let poll_interval = consumer_config.poll_interval;
    let heartbeat = heartbeats.register("Kafka poll loop");
    let cloned_managers = managers.clone();
    let cloned_shutdown = shutdown.clone();

    let poll_handle = spawn_blocking(move || {
        poll(
            poll_interval,
            consumer,
            &watermark_version,
            &cloned_managers,
            &heartbeat,
            &cloned_shutdown,
        );
    });

    let runtime_state = Arc::new(Mutex::new(Some(RuntimeState {
        poll_handle,
        probe_server,
    })));

    Ok(ProsodyConsumer {
        shutdown,
        managers,
        assignment,
        runtime_state,
        heartbeats,
        _codec: PhantomData,
    })
}

/// Builds the client and subscribes it.
///
/// Both run inside one blocking task. Subscribing blocks, and dropping a
/// `BaseConsumer` poll-loops until its queue closes, so the client lives and
/// dies inside that task. The returned context type captures no borrow, which
/// is what lets a failure arm surrender the client to a blocking drop.
///
/// # Errors
///
/// Returns [`ConsumerError`] when the context, the client, or the subscription
/// fails, or when the blocking task does not join.
async fn start_client<T, P, SP, C, D>(
    consumer_config: &ConsumerConfiguration,
    handler_provider: T,
    providers: PartitionProviders<P, SP, D>,
    reader: Reader<C>,
    watermark_version: Arc<WatermarkVersion>,
    handles: ContextHandles,
    version: Arc<str>,
) -> Result<Arc<BaseConsumer<Context<impl MakeManager + use<T, P, SP, C, D>>>>, ConsumerError>
where
    T: HandlerProvider,
    T::Handler: EventHandler<Payload = C::Payload>,
    D: Strategy<T::Handler>,
    P: TriggerStoreProvider,
    SP: PartitionStateProvider<P::Store>,
    <SP::Manager as PartitionStateManager>::Session:
        EventSession<Loader: MessageLoader<Payload = C::Payload>>,
    C: Codec,
    C::Payload: EventType + Clone + EventIdentity,
{
    let consumer_config = consumer_config.clone();
    spawn_blocking(move || {
        let consumer = new_context(
            &consumer_config,
            handler_provider,
            providers,
            reader,
            watermark_version,
            handles,
            version,
        )?
        .into_client(&client_config(&consumer_config)?)?;
        let topics = &consumer_config.subscribed_topics;
        let topics: Vec<&str> = topics.iter().map(String::as_str).collect();
        consumer.subscribe(&topics)?;
        Ok::<_, ConsumerError>(consumer)
    })
    .await
    .map_err(ConsumerError::StartupTask)?
}

/// Releases the probe port, then returns `error` for construction to fail with.
///
/// Dropping a [`ProbeServer`] only aborts its task; nothing waits for the
/// listener to close. A caller that retries construction on the same
/// port would race the old listener, so the failure path waits here instead.
async fn release_probe(probe_server: Option<ProbeServer>, error: ConsumerError) -> ConsumerError {
    if let Some(server) = probe_server {
        server.shutdown().await;
    }
    error
}

/// The primary consumer's librdkafka configuration: offsets are committed
/// automatically but stored by prosody, the client reports statistics on the
/// configured interval, and each partition fetches ahead at most
/// [`partition_prefetch`](ConsumerConfiguration::partition_prefetch).
///
/// The consumer reads ordinary records and committed transactional records
/// only. An open transaction holds back the later records of its partition.
///
/// The group uses the broker-side consumer protocol (KIP-848). The broker
/// assigns partitions and sends each member only its own changes, so a
/// rebalance never pauses the whole group. The group asks for the
/// consumer's [`Assignor`](crate::consumer::Assignor). Brokers older than
/// Kafka 4.0 reject this protocol, and librdkafka then raises a fatal error.
///
/// # Errors
///
/// [`ConsumerError::Hostname`] when the client id cannot be derived.
pub(super) fn client_config(
    consumer_config: &ConsumerConfiguration,
) -> Result<ClientConfig, ConsumerError> {
    if consumer_config.kafka.is_mock() {
        for topic in &consumer_config.subscribed_topics {
            crate::create_mock_topic(topic)
                .map_err(|message| ConsumerError::MockCluster { message })?;
        }
    }
    let bootstrap = consumer_config.kafka.bootstrap_servers().join(",");

    let prefetch = consumer_config.partition_prefetch.get();
    let mut config = base_config(bootstrap, consumer_config.connections_max_idle);
    config
        .set("client.id", hostname()?)
        .set("group.id", &consumer_config.group_id)
        .set("isolation.level", "read_committed")
        .set("enable.auto.commit", "true")
        .set(
            "auto.commit.interval.ms",
            consumer_config.commit_interval.as_millis().to_string(),
        )
        .set(
            "statistics.interval.ms",
            consumer_config.statistics_interval.as_millis().to_string(),
        )
        .set("enable.auto.offset.store", "false")
        .set("enable.partition.eof", "true")
        .set("auto.offset.reset", "earliest")
        .set("group.protocol", "consumer")
        .set(
            "group.remote.assignor",
            <&str>::from(consumer_config.assignor()),
        )
        .set(
            "queued.max.messages.kbytes",
            prefetch.div_ceil(1 << 10).to_string(),
        )
        .set("fetch.message.max.bytes", prefetch.to_string())
        .set(
            "fetch.max.bytes",
            consumer_config.fetch_max_bytes.get().to_string(),
        )
        .set(
            "fetch.queue.backoff.ms",
            FETCH_QUEUE_BACKOFF.as_millis().to_string(),
        )
        .set(
            "fetch.wait.max.ms",
            consumer_config.fetch_wait.as_millis().to_string(),
        );

    if let Some(rack) = &consumer_config.rack {
        config.set("client.rack", rack);
    }
    Ok(config)
}
