//! A partition recovers its pending batch before its first admission, and a
//! failed recovery ends the assignment.

use super::*;
use crate::producer::transaction::Ownership;
use crate::state::EventRef;
use crate::state::manager::{
    Admission, EventStateScope, PartitionStateManager, PartitionStateProvider,
};
use crate::state::session::TerminationWatch;
use crate::timers::TimerManager;
use crate::timers::store::TriggerStore;
use color_eyre::eyre::{Result, ensure};
use parking_lot::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use thiserror::Error;
use tokio::sync::watch;
use tokio::time::{interval, timeout};

/// The hang guard of each wait.
pub(super) const GUARD: Duration = Duration::from_secs(10);

/// What the test lets a recovery return, and what the partition did.
#[derive(Default)]
pub(super) struct Gate {
    /// `None` holds each recovery. `Some` ends it with that result.
    pub(super) outcome: watch::Sender<Option<Result<(), Stopped>>>,
    /// The recoveries that started.
    pub(super) calls: AtomicUsize,
    /// The number of the admission that ends its assignment, from 1, as a
    /// batch that cannot finish does. Zero selects none.
    pub(super) ending: AtomicUsize,
    /// Every assignment so far.
    pub(super) assignments: Mutex<Vec<Assignment>>,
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
pub(super) struct Stopped;

/// A memory state provider whose managers recover through [`Gate`].
#[derive(Clone)]
pub(super) struct GatedProvider {
    pub(super) inner: MemoryStateProvider,
    pub(super) gate: Arc<Gate>,
}

/// A memory state manager that recovers through [`Gate`] and counts its
/// admissions.
#[derive(Clone)]
pub(super) struct GatedManager<M> {
    inner: M,
    gate: Arc<Gate>,
    assignment: Assignment,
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
        assignment: Assignment,
    ) -> Result<Self::Manager, Self::AcquireError> {
        self.gate.assignments.lock().push(assignment.clone());
        let inner = self
            .inner
            .acquire(topic, partition, triggers, assignment.clone())
            .await?;
        Ok(GatedManager {
            inner,
            gate: self.gate.clone(),
            assignment,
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
        let admit = self.gate.admits.fetch_add(1, Ordering::AcqRel) + 1;
        if !self.gate.recovered.load(Ordering::Acquire) {
            self.gate.early.fetch_add(1, Ordering::AcqRel);
        }
        async move {
            if admit == self.gate.ending.load(Ordering::Acquire) {
                self.assignment.relinquish();
                return Admission::Abandoned;
            }
            self.inner.admit(key, timers, shutdown).await
        }
    }

    fn recover<'a, T>(
        &'a self,
        _timers: &'a TimerManager<T>,
    ) -> impl Future<Output = Result<(), Stopped>> + Send + use<'a, M, T>
    where
        T: TriggerStore,
    {
        let mut outcome = self.gate.outcome.subscribe();
        self.gate.calls.fetch_add(1, Ordering::AcqRel);
        async move {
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
pub(super) fn start_gated(
    handler: impl EventHandler<Payload = serde_json::Value> + Send + Sync + 'static,
    shutdown_timeout: Duration,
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
        ..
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
    let (partition, records, gate) = start_gated(handler.clone(), Duration::from_secs(1));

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
    let (partition, records, gate) = start_gated(handler.clone(), Duration::from_secs(1));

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
