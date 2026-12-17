//! How a partition forms its units of work: one message for each attempt, or
//! runs, and reload runs of a deferred key. The consumer mode selects the
//! strategy once, and the type of the partition loop carries it.

use futures::Stream;

use super::dispatch::{Services, process_event};
use super::fire::process_fire;
use super::keyed::{KeyManager, Runs, Singles, Unit};
use super::run::process_run;
use crate::consumer::EventHandler;
use crate::consumer::message::UncommittedEvent;
use crate::consumer::middleware::FallibleHandler;
use crate::consumer::middleware::deduplication::DedupIdentity;
use crate::consumer::middleware::run::{FireHandler, RunHandler};
use crate::error::RetryAlert;
use crate::heartbeat::Heartbeat;
use crate::loader::MessageLoader;
use crate::otel::SpanRelation;
use crate::state::manager::PartitionStateManager;
use crate::state::session::EventSession;
use crate::timers::TimerType;
use crate::timers::store::TriggerStore;
use crate::{EventIdentity, EventType};

/// Runs of live records, and reload runs of each fire of a deferred key's
/// retry timer, of at most the limit of the runs.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Reloads(pub(crate) Runs);

/// The dispatch strategy of a partition loop for the handler `T`.
///
/// [`Singles`] fits every handler, and it contains no run code. `Option<Runs>`
/// fits a handler of the framework stack, which can process runs.
/// `Option<Reloads>` fits a stack with a defer queue, which can also process
/// a fire as a reload run. `None` dispatches singles. The consumer mode makes
/// the choice once for each partition.
pub(crate) trait Strategy<T: EventHandler + Sync>: Copy + Send + Sync + 'static {
    /// Processes `events` until the stream ends or the partition drains.
    fn process<S, M, Q>(
        self,
        handler: &T,
        services: Services<'_, S, M>,
        identity: DedupIdentity<'_>,
        timer_spans: SpanRelation,
        events: Q,
        heartbeat: Heartbeat,
    ) -> impl Future<Output = ()> + Send
    where
        S: TriggerStore,
        M: PartitionStateManager<
            Session: EventSession<Loader: MessageLoader<Payload = T::Payload>>,
        >,
        Q: Stream<Item = UncommittedEvent<S, T::Payload>> + Send,
        T::Payload: Send + Sync + 'static + EventType + EventIdentity;
}

impl<T: EventHandler + Sync> Strategy<T> for Singles {
    async fn process<S, M, Q>(
        self,
        handler: &T,
        services: Services<'_, S, M>,
        identity: DedupIdentity<'_>,
        timer_spans: SpanRelation,
        events: Q,
        heartbeat: Heartbeat,
    ) where
        S: TriggerStore,
        M: PartitionStateManager<
            Session: EventSession<Loader: MessageLoader<Payload = T::Payload>>,
        >,
        Q: Stream<Item = UncommittedEvent<S, T::Payload>> + Send,
        T::Payload: Send + Sync + 'static + EventType + EventIdentity,
    {
        let process = |event| process_event(event, handler, services, identity, timer_spans);
        KeyManager::new(self, process)
            .process_messages(events, heartbeat, services.shutdown_rx.clone())
            .await;
    }
}

impl<T> Strategy<T> for Option<Runs>
where
    T: RunHandler + EventHandler<Payload = <T as FallibleHandler>::Payload> + Sync,
{
    async fn process<S, M, Q>(
        self,
        handler: &T,
        services: Services<'_, S, M>,
        identity: DedupIdentity<'_>,
        timer_spans: SpanRelation,
        events: Q,
        heartbeat: Heartbeat,
    ) where
        S: TriggerStore,
        M: PartitionStateManager<
            Session: EventSession<Loader: MessageLoader<Payload = <T as EventHandler>::Payload>>,
        >,
        Q: Stream<Item = UncommittedEvent<S, <T as EventHandler>::Payload>> + Send,
        <T as EventHandler>::Payload: Send + Sync + 'static + EventType + EventIdentity,
    {
        let Some(runs) = self else {
            return Singles
                .process(handler, services, identity, timer_spans, events, heartbeat)
                .await;
        };
        let alert = RetryAlert::default();
        let alert = &alert;
        let process = |unit| async move {
            match unit {
                Unit::One(event) => {
                    process_event(event, handler, services, identity, timer_spans).await;
                }
                Unit::Run(run) => process_run(run, handler, services, identity, alert).await,
            }
        };
        KeyManager::new(runs, process)
            .process_messages(events, heartbeat, services.shutdown_rx.clone())
            .await;
    }
}

/// A fire of a deferred key's retry timer goes to the fire dispatch. Each
/// other unit goes as under `Option<Runs>`.
impl<T> Strategy<T> for Option<Reloads>
where
    T: RunHandler + FireHandler + EventHandler<Payload = <T as FallibleHandler>::Payload> + Sync,
{
    async fn process<S, M, Q>(
        self,
        handler: &T,
        services: Services<'_, S, M>,
        identity: DedupIdentity<'_>,
        timer_spans: SpanRelation,
        events: Q,
        heartbeat: Heartbeat,
    ) where
        S: TriggerStore,
        M: PartitionStateManager<
            Session: EventSession<Loader: MessageLoader<Payload = <T as EventHandler>::Payload>>,
        >,
        Q: Stream<Item = UncommittedEvent<S, <T as EventHandler>::Payload>> + Send,
        <T as EventHandler>::Payload: Send + Sync + 'static + EventType + EventIdentity,
    {
        let Some(Reloads(runs)) = self else {
            return Singles
                .process(handler, services, identity, timer_spans, events, heartbeat)
                .await;
        };
        let alert = RetryAlert::default();
        let alert = &alert;
        let process = |unit| async move {
            match unit {
                Unit::One(UncommittedEvent::Timer(timer))
                    if timer.timer_type() == TimerType::DeferredMessage =>
                {
                    let limit = runs.limit();
                    process_fire(timer, limit, handler, services, timer_spans, alert).await;
                }
                Unit::One(event) => {
                    process_event(event, handler, services, identity, timer_spans).await;
                }
                Unit::Run(run) => process_run(run, handler, services, identity, alert).await,
            }
        };
        KeyManager::new(runs, process)
            .process_messages(events, heartbeat, services.shutdown_rx.clone())
            .await;
    }
}
