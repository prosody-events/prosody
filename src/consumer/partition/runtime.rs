use std::fmt::Display;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use aho_corasick::AhoCorasick;
use async_stream::stream;
use futures::stream::select;
use futures::{Stream, StreamExt, pin_mut};
use tokio::spawn;
use tokio::sync::watch;
use tokio::task::coop::cooperative;
use tokio::time::sleep;

use super::dispatch::{Services, build_message_stream};
use super::strategy::Strategy;
use super::{
    PartitionConfiguration, PartitionContext, PartitionInfo, ShutdownPhase, Stop, metrics,
};
use crate::consumer::EventHandler;
use crate::consumer::message::{ConsumerRecord, UncommittedEvent};
use crate::consumer::middleware::deduplication::DedupIdentity;
use crate::error::{ClassifyError, RetryAlert, log_at};
use crate::heartbeat::Heartbeat;
use crate::loader::MessageLoader;
use crate::otel::SpanRelation;
use crate::state::manager::{PartitionStateManager, PartitionStateProvider};
use crate::state::session::EventSession;
use crate::telemetry::sender::TelemetrySender;
use crate::timers::store::{Segment, TriggerStore, TriggerStoreProvider};
use crate::timers::{TimerManager, TimerManagerConfig, TimerSemaphores};
use crate::{EventIdentity, EventType};

/// Runs `init` until it succeeds or the partition drains, and returns `None`
/// at a drain. The partition processes no events until `init` succeeds, so a
/// failure that does not heal alerts once.
async fn retry_init<R, E, Fut>(
    shutdown_rx: &watch::Receiver<ShutdownPhase>,
    partition: &PartitionInfo,
    what: &str,
    mut init: impl FnMut() -> Fut,
) -> Option<R>
where
    Fut: Future<Output = Result<R, E>>,
    E: ClassifyError + Display,
{
    let alert = RetryAlert::default();
    let draining = || *shutdown_rx.borrow() >= ShutdownPhase::Draining;
    while !draining() {
        let error = match init().await {
            Ok(value) => return Some(value),
            Err(error) => error,
        };
        // A failure from a revoke is expected, so it does not alert.
        if draining() {
            break;
        }
        log_at!(
            alert.level(error.classify_error()),
            topic = %partition.topic,
            partition = partition.partition,
            "Prosody cannot {what}: {error:#}. The partition processes no events while \
             Prosody retries every second."
        );
        sleep(Duration::from_secs(1)).await;
    }
    None
}

/// Store-agnostic fields extracted from [`PartitionConfiguration`] for
/// [`run_partition`].
struct PartitionParams<D> {
    group_id: Arc<str>,
    version: Arc<str>,
    allowed_events: Option<AhoCorasick>,
    timer_semaphores: Arc<TimerSemaphores>,
    telemetry_sender: TelemetrySender,
    timer_spans: SpanRelation,
    strategy: D,
}

/// Extracts the store from the provider `S` and the state manager from the
/// provider `SP`, then delegates to [`run_partition`], which is generic
/// only over `S::Store` and `SP::Manager`. This keeps the provider types
/// out of the long-lived coroutine state machine, preventing future-size
/// explosion with the deeply nested middleware handler type `T`.
///
/// Shuts the handler down when the partition ends, also when a revoke ends
/// it during startup. A stopped partition then keeps its heartbeat without a
/// beat until it drains, so the stall detection reports it.
pub(super) async fn handle_messages<T, D, S, SP, P, Q>(
    config: PartitionConfiguration<S, SP, P, D>,
    partition_info: PartitionInfo,
    handler: T,
    queue: Option<<S::Store as TriggerStore>::Queue>,
    context: PartitionContext<Q>,
) where
    Q: Stream<Item = ConsumerRecord<P>> + Send,
    T: EventHandler<Payload = P> + Sync,
    D: Strategy<T>,
    S: TriggerStoreProvider,
    SP: PartitionStateProvider<S::Store>,
    <SP::Manager as PartitionStateManager>::Session:
        EventSession<Loader: MessageLoader<Payload = P>>,
    P: Send + Sync + 'static + EventType + EventIdentity,
{
    let PartitionConfiguration {
        group_id,
        version,
        allowed_events,
        trigger_provider,
        state_provider,
        timer_slab_size,
        timer_semaphores,
        telemetry_sender,
        timer_spans,
        strategy,
        ..
    } = config;

    let segment = Segment::for_partition(
        &group_id,
        partition_info.topic,
        partition_info.partition,
        timer_slab_size,
    );
    let mut trigger_store = trigger_provider.create_store(segment);
    if let Some(queue) = queue {
        trigger_store = trigger_store.with_queue(queue);
    }
    let mut drain = context.shutdown_rx.clone();

    // Acquisition validates descriptor identities before event dispatch.
    let state_manager = retry_init(
        &context.shutdown_rx,
        &partition_info,
        "get the keyed-state manager",
        || {
            state_provider.acquire(
                partition_info.topic,
                partition_info.partition,
                trigger_store.clone(),
                context.shutdown_rx.clone(),
            )
        },
    )
    .await;

    let stopped = if let Some(state_manager) = state_manager {
        let params = PartitionParams {
            group_id,
            version,
            allowed_events,
            timer_semaphores,
            telemetry_sender,
            timer_spans,
            strategy,
        };
        run_partition(
            trigger_store,
            state_manager,
            partition_info,
            &handler,
            context,
            params,
        )
        .await
    } else {
        None
    };

    handler.shutdown().await;
    if let Some(heartbeat) = stopped {
        drop(
            drain
                .wait_for(|phase| *phase >= ShutdownPhase::Draining)
                .await,
        );
        drop(heartbeat);
    }
}

/// Core partition loop. Returns the heartbeat of a partition that a recovery
/// failure stopped.
async fn run_partition<T, D, S, M, P, Q>(
    trigger_store: S,
    state_manager: M,
    partition_info: PartitionInfo,
    handler: &T,
    context: PartitionContext<Q>,
    params: PartitionParams<D>,
) -> Option<Heartbeat>
where
    Q: Stream<Item = ConsumerRecord<P>> + Send,
    T: EventHandler<Payload = P> + Sync,
    D: Strategy<T>,
    S: TriggerStore,
    M: PartitionStateManager<Session: EventSession<Loader: MessageLoader<Payload = P>>>,
    P: Send + Sync + 'static + EventType + EventIdentity,
{
    let PartitionParams {
        group_id,
        version,
        allowed_events,
        timer_semaphores,
        telemetry_sender,
        timer_spans,
        strategy,
    } = params;
    let PartitionContext {
        offsets,
        records,
        heartbeats,
        shutdown_rx,
    } = context;

    let mut highest_offset_seen = -1;

    let message_events = build_message_stream::<S, P, _>(
        &offsets,
        records,
        &group_id,
        &mut highest_offset_seen,
        allowed_events.as_ref(),
    );

    let (timer_stream, timer_manager) = retry_init(
        &shutdown_rx,
        &partition_info,
        "start the timer manager",
        || {
            let config = TimerManagerConfig {
                store: trigger_store.clone(),
                telemetry: telemetry_sender
                    .partition_sender(partition_info.topic, partition_info.partition),
                source: group_id.clone(),
            };
            TimerManager::new(
                config,
                heartbeats.clone(),
                shutdown_rx.clone(),
                timer_semaphores.clone(),
            )
        },
    )
    .await?;

    let stop = Stop::new(partition_info.topic, partition_info.partition);
    let services = Services {
        shutdown_rx: &shutdown_rx,
        timer_manager: &timer_manager,
        state_manager: &state_manager,
        stop: &stop,
    };

    // The pending batch of an earlier owner finishes before the first
    // admission. A revoke stops recovery, and the next owner recovers again.
    // The heartbeat starts first, so the stall detection reports a recovery
    // that does not end.
    let heartbeat = heartbeats.register("event processor");
    let mut drain = shutdown_rx.clone();
    tokio::select! {
        recovered = services.recover() => {
            if !recovered {
                return Some(heartbeat);
            }
        }
        _ = drain.wait_for(|phase| *phase >= ShutdownPhase::Draining) => return None,
    }

    spawn(metrics::run(
        timer_manager.clone(),
        group_id.clone(),
        partition_info.topic,
        partition_info.partition,
        shutdown_rx.clone(),
    ));

    let timer_events = stream! {
        pin_mut!(timer_stream);
        while let Some(timer) = cooperative(timer_stream.next()).await {
            yield UncommittedEvent::<S, P>::Timer(timer);
        }
    };

    let identity = DedupIdentity {
        version: version.as_ref(),
        group_id: group_id.as_ref(),
        topic: partition_info.topic.as_ref(),
        partition: partition_info.partition,
    };
    strategy
        .process(
            handler,
            services,
            identity,
            timer_spans,
            select(message_events, timer_events).take_until(stop.wait()),
            heartbeat.clone(),
        )
        .await;
    stop.is_set().then_some(heartbeat)
}
