//! How a partition forms its units of work: one message for each attempt, or
//! runs. The consumer mode selects the strategy once, and the type of the
//! partition loop carries it.

use futures::Stream;
use tokio::sync::watch;

use super::ShutdownPhase;
use super::dispatch::{Services, process_event};
use super::keyed::{KeyManager, Runs, Singles, Unit};
use super::run::process_run;
use crate::consumer::EventHandler;
use crate::consumer::message::UncommittedEvent;
use crate::consumer::middleware::FallibleHandler;
use crate::consumer::middleware::deduplication::DedupIdentity;
use crate::consumer::middleware::run::RunHandler;
use crate::heartbeat::Heartbeat;
use crate::loader::MessageLoader;
use crate::otel::SpanRelation;
use crate::state::manager::PartitionStateManager;
use crate::state::session::EventSession;
use crate::timers::store::{SegmentVersion, TriggerStore};
use crate::{EventIdentity, EventType};

/// The dispatch strategy of a partition loop for the handler `T`.
///
/// [`Singles`] fits every handler, and it contains no run code. `Option<Runs>`
/// fits a handler of the framework stack, which can process runs. `None`
/// dispatches every message alone.
pub(crate) trait Strategy<T: EventHandler + Sync>: Copy + Send + Sync + 'static {
    /// The lowest timer segment layout of the partition. A partition that
    /// can write a run list needs V5, so a release that does not know run
    /// lists refuses it.
    fn layout(self) -> SegmentVersion;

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
    fn layout(self) -> SegmentVersion {
        SegmentVersion::V4
    }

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
        let process = |event, arrival| {
            process_event(event, arrival, handler, services, identity, timer_spans)
        };
        KeyManager::new(self, process)
            .process_messages(events, heartbeat, shutdown(services))
            .await;
    }
}

impl<T> Strategy<T> for Option<Runs>
where
    T: RunHandler + EventHandler<Payload = <T as FallibleHandler>::Payload> + Sync,
{
    fn layout(self) -> SegmentVersion {
        match self {
            Some(_) => SegmentVersion::V5,
            None => SegmentVersion::V4,
        }
    }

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
        let process = |unit, arrival| async move {
            match unit {
                Unit::One(event) => {
                    process_event(event, arrival, handler, services, identity, timer_spans).await;
                }
                Unit::Run(run) => process_run(run, handler, services, identity).await,
            }
        };
        KeyManager::new(self, process)
            .process_messages(events, heartbeat, shutdown(services))
            .await;
    }
}

/// The shutdown receiver of a partition loop.
fn shutdown<S: TriggerStore, M>(services: Services<'_, S, M>) -> watch::Receiver<ShutdownPhase> {
    services.shutdown_rx.clone()
}
