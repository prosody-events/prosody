use std::fmt::Display;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;
use tracing::error;

use aho_corasick::AhoCorasick;
use async_stream::stream;
use futures::stream::select;
use futures::{Stream, StreamExt, pin_mut};
use tokio::spawn;
use tokio::task::coop::cooperative;
use tokio::time::sleep;

use super::dispatch::{Services, build_message_stream};
use super::strategy::Strategy;
use super::{Assignment, PartitionConfiguration, PartitionContext, PartitionInfo, metrics};
use crate::consumer::EventHandler;
use crate::consumer::message::{ConsumerRecord, UncommittedEvent};
use crate::consumer::middleware::deduplication::DedupIdentity;
use crate::error::{ClassifyError, RetryAlert, log_at};
use crate::loader::MessageLoader;
use crate::otel::SpanRelation;
use crate::producer::transaction::Ownership;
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
    assignment: &Assignment,
    partition: &PartitionInfo,
    what: &str,
    mut init: impl FnMut() -> Fut,
) -> Option<R>
where
    Fut: Future<Output = Result<R, E>>,
    E: ClassifyError + Display,
{
    let alert = RetryAlert::default();
    let attempts = async {
        loop {
            let error = match init().await {
                Ok(value) => return value,
                Err(error) => error,
            };
            log_at!(
                alert.level(error.classify_error()),
                topic = %partition.topic,
                partition = partition.partition,
                "Prosody cannot {what}: {error:#}. The partition processes no events while \
                 Prosody retries every second."
            );
            sleep(Duration::from_secs(1)).await;
        }
    };
    tokio::select! {
        biased;
        () = assignment.revoked() => None,
        value = attempts => Some(value),
    }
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
/// it during startup. The poll loop replaces a task that ends before revoke.
pub(super) async fn handle_messages<T, D, S, SP, P, Q>(
    config: PartitionConfiguration<S, SP, P, D>,
    partition_info: PartitionInfo,
    handler: T,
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
    let trigger_store = trigger_provider.create_store(segment);

    // Acquisition validates descriptor identities before event dispatch.
    let state_manager = retry_init(
        &context.assignment,
        &partition_info,
        "get the keyed-state manager",
        || {
            state_provider.acquire(
                partition_info.topic,
                partition_info.partition,
                trigger_store.clone(),
                context.assignment.clone(),
            )
        },
    )
    .await;

    if let Some(state_manager) = state_manager {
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
        .await;
    }
    handler.shutdown().await;
}

/// Runs until shutdown or a failure that requires fresh partition state.
async fn run_partition<T, D, S, M, P, Q>(
    trigger_store: S,
    state_manager: M,
    partition_info: PartitionInfo,
    handler: &T,
    context: PartitionContext<Q>,
    params: PartitionParams<D>,
) -> Option<()>
where
    Q: Stream<Item = ConsumerRecord<P>> + Send,
    T: EventHandler<Payload = P> + Sync,
    D: Strategy<T>,
    S: TriggerStore,
    M: PartitionStateManager<Session: EventSession<Loader: MessageLoader<Payload = P>>>,
    P: Send + Sync + 'static + EventType + EventIdentity,
{
    let PartitionParams {
        group_id, version, ..
    } = params;
    let PartitionContext {
        offsets,
        records,
        heartbeats,
        assignment,
    } = context;
    let mut highest_offset_seen = -1;

    let message_events = build_message_stream::<S, P, _>(
        &offsets,
        records,
        &group_id,
        &mut highest_offset_seen,
        params.allowed_events.as_ref(),
    );

    let (timer_stream, timer_manager) = retry_init(
        &assignment,
        &partition_info,
        "start the timer manager",
        || {
            let config = TimerManagerConfig {
                store: trigger_store.clone(),
                telemetry: params
                    .telemetry_sender
                    .partition_sender(partition_info.topic, partition_info.partition),
                source: group_id.clone(),
            };
            TimerManager::new(
                config,
                heartbeats.clone(),
                &assignment,
                params.timer_semaphores.clone(),
            )
        },
    )
    .await?;

    // The pending batch of an earlier owner finishes before the first
    // admission. A revoke stops recovery, and the next owner recovers again.
    // The heartbeat starts first, so the stall detection reports a recovery
    // that does not end.
    let heartbeat = heartbeats.register("event processor");
    tokio::select! {
        () = assignment.revoked() => return None,
        recovered = state_manager.recover(&timer_manager) => {
            if let Err(error) = recovered {
                // A revoke that stops recovery is routine.
                if assignment.relinquish() {
                    error!(
                        topic = %partition_info.topic,
                        partition = partition_info.partition,
                        "Prosody will restart the partition and recover its pending batch. \
                         {error:#}"
                    );
                }
                return None;
            }
        }
    }

    if let Some(reads) = assignment.reads.get()
        && let Some(owner) = reads.pending.lock().take()
    {
        spawn(owner.serve(reads.clone(), assignment.subscribe()));
    }

    spawn(metrics::run(
        timer_manager.clone(),
        group_id.clone(),
        partition_info.topic,
        partition_info.partition,
        assignment.subscribe(),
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
    let services = Services {
        timer_manager: &timer_manager,
        state_manager: &state_manager,
        assignment: &assignment,
    };
    params
        .strategy
        .process(
            handler,
            services,
            identity,
            params.timer_spans,
            select(message_events, timer_events),
            heartbeat,
        )
        .await;
    Some(())
}
