//! A partition recovers its pending batch before each admission, and a
//! failed recovery stops the partition.

use super::*;
use crate::consumer::config::startup::MaxUncommitted;
use crate::consumer::kafka_context::PartitionProviders;
use crate::consumer::middleware::CloneProvider;
use crate::consumer::wiring::runtime::{StartupServices, initialize_consumer};
use crate::kafka::base_config;
use crate::state::EventRef;
use crate::state::fjall::OwnedPartitions;
use crate::state::manager::{
    Admission, EventStateScope, PartitionStateManager, PartitionStateProvider,
};
use crate::state::session::TerminationWatch;
use crate::test_util::{
    TEST_RUNTIME,
    kafka::{BOOTSTRAP, consumer, with_topic},
};
use crate::timers::TimerManager;
use crate::timers::store::TriggerStore;
use crate::{JsonCodec, KafkaCluster};
use color_eyre::eyre::{Result, ensure};
use rdkafka::producer::{FutureProducer, FutureRecord};
use std::sync::atomic::{AtomicBool, Ordering};
use thiserror::Error;
use tokio::sync::{Notify, watch};
use tokio::time::{interval, timeout};
use uuid::Uuid;

/// The hang guard of each wait.
const GUARD: Duration = Duration::from_secs(10);

/// What the test lets a recovery return, and what the partition did.
#[derive(Default)]
struct Gate {
    /// `None` holds each recovery. `Some` ends it with that result.
    outcome: watch::Sender<Option<Result<(), Stopped>>>,
    /// The recoveries that started.
    calls: AtomicUsize,
    /// The number of the recovery that waits for `fail`, from 1. Zero
    /// selects none.
    failing: AtomicUsize,
    /// Ends the selected recovery with [`Stopped`].
    fail: Notify,
    /// Whether a recovery returned `Ok`.
    recovered: AtomicBool,
    /// The admissions of the partition.
    admits: AtomicUsize,
    /// The admissions that started before a recovery returned `Ok`.
    early: AtomicUsize,
}

/// The error of a recovery that the test stops.
#[derive(Clone, Copy, Debug, Error)]
#[error("the test stopped recovery")]
struct Stopped;

/// A memory state provider whose managers recover through [`Gate`].
#[derive(Clone)]
struct GatedProvider {
    inner: MemoryStateProvider,
    gate: Arc<Gate>,
}

/// A memory state manager that recovers through [`Gate`] and counts its
/// admissions.
#[derive(Clone)]
struct GatedManager<M> {
    inner: M,
    gate: Arc<Gate>,
}

/// A [`TestHandler`] that also signals its shutdown.
#[derive(Clone)]
struct Signalling {
    inner: TestHandler,
    shutdown: Arc<watch::Sender<bool>>,
}

impl<T> PartitionStateProvider<T> for GatedProvider
where
    T: Send + 'static,
    MemoryStateProvider: PartitionStateProvider<T>,
{
    type AcquireError = <MemoryStateProvider as PartitionStateProvider<T>>::AcquireError;
    type Manager = GatedManager<<MemoryStateProvider as PartitionStateProvider<T>>::Manager>;

    async fn acquire(
        &self,
        topic: Topic,
        partition: Partition,
        triggers: T,
        phase: watch::Receiver<ShutdownPhase>,
    ) -> Result<Self::Manager, Self::AcquireError> {
        let inner = self
            .inner
            .acquire(topic, partition, triggers, phase)
            .await?;
        Ok(GatedManager {
            inner,
            gate: self.gate.clone(),
        })
    }
}

impl<M: PartitionStateManager> PartitionStateManager for GatedManager<M> {
    type RecoverError = Stopped;
    type Session = M::Session;

    fn session(
        &self,
        key: Key,
        event: EventRef,
        termination: TerminationWatch,
    ) -> EventStateScope<Self::Session> {
        self.inner.session(key, event, termination)
    }

    fn admit<'a, T>(
        &'a self,
        key: Key,
        timers: &'a TimerManager<T>,
        shutdown: &'a watch::Receiver<ShutdownPhase>,
    ) -> impl Future<Output = Admission> + Send + use<'a, M, T>
    where
        T: TriggerStore,
    {
        self.gate.admits.fetch_add(1, Ordering::AcqRel);
        if !self.gate.recovered.load(Ordering::Acquire) {
            self.gate.early.fetch_add(1, Ordering::AcqRel);
        }
        self.inner.admit(key, timers, shutdown)
    }

    fn recover<'a, T>(
        &'a self,
        _timers: &'a TimerManager<T>,
    ) -> impl Future<Output = Result<(), Stopped>> + Send + use<'a, M, T>
    where
        T: TriggerStore,
    {
        let mut outcome = self.gate.outcome.subscribe();
        let call = self.gate.calls.fetch_add(1, Ordering::AcqRel) + 1;
        let failing = self.gate.failing.load(Ordering::Acquire) == call;
        async move {
            if failing {
                self.gate.fail.notified().await;
                return Err(Stopped);
            }
            let result = match outcome.wait_for(Option::is_some).await {
                Ok(result) => (*result).unwrap_or(Err(Stopped)),
                Err(_) => Err(Stopped),
            };
            if result.is_ok() {
                self.gate.recovered.store(true, Ordering::Release);
            }
            result
        }
    }
}

impl EventHandler for Signalling {
    type Payload = serde_json::Value;

    fn on_message<C>(
        &self,
        context: C,
        message: UncommittedMessage<serde_json::Value>,
        demand_type: DemandType,
    ) -> impl Future<Output = ()> + Send
    where
        C: EventContext<Payload = Self::Payload>,
    {
        self.inner.on_message(context, message, demand_type)
    }

    async fn on_excise<C>(
        &self,
        context: C,
        message: UncommittedMessage<()>,
        demand_type: DemandType,
    ) where
        C: EventContext<Payload = Self::Payload>,
    {
        self.inner.on_excise(context, message, demand_type).await;
    }

    async fn on_timer<C, U>(&self, context: C, timer: U, demand_type: DemandType)
    where
        C: EventContext<Payload = Self::Payload>,
        U: UncommittedTimer,
    {
        self.inner.on_timer(context, timer, demand_type).await;
    }

    async fn shutdown(self) {
        self.shutdown.send_replace(true);
        self.inner.shutdown().await;
    }
}

/// Starts a partition whose recovery waits for the returned gate.
fn start_gated(
    handler: Signalling,
) -> (
    PartitionManager,
    Sender<ConsumerRecord<serde_json::Value>>,
    Arc<Gate>,
) {
    let gate = Arc::new(Gate::default());
    let PartitionConfiguration {
        group_id,
        max_uncommitted,
        allowed_events,
        shutdown_timeout,
        stall_threshold,
        watermark_version,
        version,
        trigger_provider,
        state_provider,
        timer_slab_size,
        timer_semaphores,
        telemetry_sender,
        timer_spans,
        strategy,
        _payload: payload,
    } = default_config();
    let config = PartitionConfiguration {
        group_id,
        max_uncommitted,
        allowed_events,
        shutdown_timeout,
        stall_threshold,
        watermark_version,
        version,
        trigger_provider,
        state_provider: GatedProvider {
            inner: state_provider,
            gate: gate.clone(),
        },
        timer_slab_size,
        timer_semaphores,
        telemetry_sender,
        timer_spans,
        strategy,
        _payload: payload,
    };
    let (records, receiver) = channel(RECORD_CAPACITY);
    let manager = PartitionManager::new(config, handler, "test-topic".into(), 0, |_| {
        ReceiverStream::new(receiver)
    });
    (manager, records, gate)
}

/// A handler and the receiver of its shutdown signal.
fn signalling() -> (Signalling, watch::Receiver<bool>) {
    let (shutdown, receiver) = watch::channel(false);
    let handler = Signalling {
        inner: TestHandler::new(),
        shutdown: Arc::new(shutdown),
    };
    (handler, receiver)
}

/// A message that arrives while recovery runs waits for it, and no admission
/// starts before recovery returns.
#[tokio::test]
async fn recovery_ends_before_the_first_admission() -> Result<()> {
    init_test_logging();
    let (handler, _shutdown) = signalling();
    let (partition, records, gate) = start_gated(handler.clone());

    records
        .send(ConsumerRecord::Message(create_test_message(0, "key")?))
        .await?;
    gate.outcome.send_replace(Some(Ok(())));
    wait_for_processed_offsets(&handler.inner, 1, GUARD).await?;
    partition.shutdown().await;

    let early = gate.early.load(Ordering::Acquire);
    ensure!(
        early == 0,
        "{early} admissions started before recovery ended"
    );
    ensure!(
        gate.admits.load(Ordering::Acquire) > 0,
        "the message never reached admission"
    );
    Ok(())
}

/// A stopped recovery ends the partition before any admission, so the
/// partition processes no events, and the stall detection reports it.
#[tokio::test]
async fn a_stopped_recovery_processes_no_events() -> Result<()> {
    init_test_logging();
    let (handler, mut shutdown) = signalling();
    let (partition, records, gate) = start_gated(handler.clone());

    records
        .send(ConsumerRecord::Message(create_test_message(0, "key")?))
        .await?;
    gate.outcome.send_replace(Some(Err(Stopped)));
    timeout(GUARD, shutdown.wait_for(|ended| *ended))
        .await
        .map_err(|_| eyre!("the partition kept running after its recovery stopped"))??;

    let admits = gate.admits.load(Ordering::Acquire);
    ensure!(
        admits == 0,
        "{admits} admissions started after recovery stopped"
    );
    let processed = handler.inner.processed_offsets.lock().await.len();
    ensure!(processed == 0, "the partition processed {processed} events");
    reports_stall(&partition).await?;
    partition.shutdown().await;
    Ok(())
}

/// A recovery that fails before an admission stops the partition, as a
/// stopped recovery at the assignment does. The partition ends, and no later
/// event on any key admits, runs, or commits its offset. A message of the
/// same key that waited for the failed event releases its offset too. The
/// stall detection reports the partition.
#[tokio::test]
async fn a_recovery_error_before_an_admission_stops_the_partition() -> Result<()> {
    init_test_logging();
    let (handler, mut shutdown) = signalling();
    let (partition, records, gate) = start_gated(handler.clone());
    let message = |offset, key| create_test_message(offset, key).map(ConsumerRecord::Message);

    gate.outcome.send_replace(Some(Ok(())));
    records.send(message(0, "a")?).await?;
    wait_for_processed_offsets(&handler.inner, 1, GUARD).await?;

    // The assignment and message 0 recovered. Message 1 waits in its
    // recovery, so message 2 of the same key waits behind it. Message 3
    // processes, so message 2 left the stream before the failure.
    gate.failing.store(3, Ordering::Release);
    records.send(message(1, "b")?).await?;
    records.send(message(2, "b")?).await?;
    records.send(message(3, "c")?).await?;
    wait_for_processed_offsets(&handler.inner, 2, GUARD).await?;
    let admits = gate.admits.load(Ordering::Acquire);
    gate.fail.notify_one();
    timeout(GUARD, shutdown.wait_for(|ended| *ended))
        .await
        .map_err(|_| eyre!("the partition kept running after its recovery failed"))??;

    let later = gate.admits.load(Ordering::Acquire) - admits;
    ensure!(later == 0, "{later} admissions started after the failure");
    let processed = handler.inner.processed_offsets.lock().await.clone();
    ensure!(processed == [0, 3], "the partition processed {processed:?}");
    let watermark = partition.watermark();
    ensure!(watermark == Some(0), "the watermark moved to {watermark:?}");
    reports_stall(&partition).await?;
    partition.shutdown().await;
    Ok(())
}

/// The poll loop must be able to replace a stopped task.
async fn reports_stall(partition: &PartitionManager) -> Result<()> {
    let mut ticks = interval(Duration::from_millis(50));
    let stalled = async {
        while !partition.handle.is_finished() || !partition.is_stalled() {
            ticks.tick().await;
        }
    };
    timeout(GUARD, stalled)
        .await
        .map_err(|_| eyre!("the stall detection does not report the stopped partition"))
}

/// Fail the first or last admission. Kafka already holds both inputs.
/// The replacement must replay the gap without repeating the committed prefix.
#[test]
fn a_failed_partition_resumes_without_another_record() -> Result<()> {
    TEST_RUNTIME.block_on(async {
        for call in [2, 3] {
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
                gate.failing.store(call, Ordering::Release);
                gate.fail.notify_one();
                let handler = TestHandler::new();
                let config = consumer()
                    .group_id(topic)
                    .subscribed_topics(&[topic.to_owned()])
                    .build(&KafkaCluster::new(vec![BOOTSTRAP.to_owned()])?)?;
                let client = initialize_consumer::<_, _, _, JsonCodec, _>(
                    &config,
                    CloneProvider::new(handler.clone()),
                    PartitionProviders {
                        triggers: InMemoryTriggerStoreProvider::new(),
                        state: GatedProvider {
                            inner: memory_state_provider(CollectionDefRegistry::default()),
                            gate: gate.clone(),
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
                let result = wait_for_processed_offsets(&handler, 2, Duration::from_secs(30)).await;
                client.shutdown().await;
                result?;
                ensure!(*handler.processed_offsets.lock().await == [0, 1]);
                ensure!(gate.calls.load(Ordering::Acquire) == 5);
                Ok(())
            })
            .await?;
        }
        Ok(())
    })
}
