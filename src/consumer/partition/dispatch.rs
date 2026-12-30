use std::future::{Future, Ready, ready};

use aho_corasick::{AhoCorasick, Anchored, Input};
use async_stream::stream;
use educe::Educe;
use futures::{FutureExt, Stream, StreamExt, pin_mut};
use tokio::sync::watch;
use tracing::{Instrument, debug, debug_span, error, info_span};

use super::Assignment;
use crate::consumer::event_context::PartitionEventContext;
use crate::consumer::message::{
    ConsumerMessage, ConsumerRecord, UncommittedEvent, UncommittedMessage,
};
use crate::consumer::middleware::deduplication::{DedupIdentity, dedup_uuid_for_message};
use crate::consumer::middleware::run::{ReloadRun, Replay, RunHandler};
use crate::consumer::partition::offsets::OffsetTracker;
use crate::consumer::{DemandType, EventHandler, Keyed, Uncommitted};
use crate::error::RetryAlert;
use crate::loader::MessageLoader;
use crate::otel::SpanRelation;
use crate::producer::transaction::Ownership;
use crate::state::manager::{Admission, PartitionStateManager};
use crate::state::session::{EventSession, TerminationWatch};
use crate::state::{EventRef, TimerEventRef};
use crate::timers::store::TriggerStore;
use crate::timers::{FiringTimer, PendingTimer, TimerManager, TimerType, UncommittedTimer};
use crate::{EventIdentity, EventType, Key, ProcessScope};

/// The timer manager, the state manager and the assignment of one partition,
/// which each event's dispatch borrows.
#[derive(Educe)]
#[educe(Clone, Copy)]
pub(crate) struct Services<'a, S: TriggerStore, M> {
    pub(crate) timer_manager: &'a TimerManager<S>,
    pub(crate) state_manager: &'a M,
    pub(crate) assignment: &'a Assignment,
}

impl<S: TriggerStore, M: PartitionStateManager> Services<'_, S, M> {
    /// A run starts only if the partition still owns the key after admission.
    pub(super) async fn admit_run(self, key: &Key) -> bool {
        self.assignment.owned()
            && self
                .state_manager
                .admit(
                    key.clone(),
                    self.timer_manager,
                    &self.assignment.subscribe(),
                )
                .await
                == Admission::Fresh
            && self.assignment.owned()
    }

    /// Opens a keyed-state session on `key` for one dispatch, runs `dispatch`
    /// on its context through
    /// [`EventStateScope::run`](crate::state::manager::EventStateScope::run),
    /// and then invalidates the context.
    ///
    /// The run ends the scope under the gate, while per-key serialization
    /// still holds the key. So the next event for this key reads no dirty
    /// state of this one.
    pub(super) async fn dispatch<F, Fut>(
        self,
        key: Key,
        event: EventRef,
        dispatch: F,
    ) -> Fut::Output
    where
        M::Session: EventSession<Loader: MessageLoader>,
        F: FnOnce(PartitionEventContext<S, M::Session>) -> Fut,
        Fut: Future,
    {
        let (cancel_tx, cancel_rx) = watch::channel(false);
        let watch = TerminationWatch::new(self.assignment.subscribe(), cancel_rx.clone());
        let scope = self.state_manager.session(key.clone(), event, watch);
        let (context, output) = scope
            .run(|session| {
                let context = PartitionEventContext::new(
                    key,
                    self.assignment.subscribe(),
                    (cancel_tx, cancel_rx),
                    self.timer_manager.clone(),
                    session,
                );
                dispatch(context.clone()).map(|output| (context, output))
            })
            .await;
        context.invalidate();
        output
    }
}

/// Processes one event in a fresh keyed-state session.
pub(crate) async fn process_event<T, S, M, P>(
    event: UncommittedEvent<S, P>,
    handler: &T,
    services: Services<'_, S, M>,
    dedup_identity: DedupIdentity<'_>,
    timer_spans: SpanRelation,
) where
    T: EventHandler<Payload = P>,
    S: TriggerStore,
    M: PartitionStateManager<Session: EventSession<Loader: MessageLoader<Payload = P>>>,
    P: Send + Sync + 'static + EventIdentity,
{
    if !services.assignment.owned() {
        match event {
            UncommittedEvent::Message(message) => message.abort().await,
            UncommittedEvent::Excise(message) => message.abort().await,
            UncommittedEvent::Timer(timer) => timer.abandon(),
        }
        return;
    }
    let key = event.key().clone();
    let admission = services
        .state_manager
        .admit(
            key,
            services.timer_manager,
            &services.assignment.subscribe(),
        )
        .await;
    match event {
        UncommittedEvent::Message(message) => {
            process_record(
                message,
                |context, message| handler.on_message(context, message, DemandType::Normal),
                services,
                dedup_identity,
                admission,
            )
            .await;
        }
        UncommittedEvent::Excise(message) => {
            process_record(
                message,
                |context, message| handler.on_excise(context, message, DemandType::Normal),
                services,
                dedup_identity,
                admission,
            )
            .await;
        }
        UncommittedEvent::Timer(timer) => {
            process_timer(timer, handler, services, timer_spans, admission).await;
        }
    }
}

async fn process_record<S, M, Q, F, Fut>(
    message: UncommittedMessage<Q>,
    dispatch: F,
    services: Services<'_, S, M>,
    dedup_identity: DedupIdentity<'_>,
    admission: Admission,
) where
    S: TriggerStore,
    M: PartitionStateManager<Session: EventSession<Loader: MessageLoader>>,
    Q: Send + Sync + 'static + EventIdentity,
    F: FnOnce(PartitionEventContext<S, M::Session>, UncommittedMessage<Q>) -> Fut,
    Fut: Future<Output = ()>,
{
    if admission == Admission::Abandoned {
        message.abort().await;
        return;
    }
    // Derive the dedup id for every message — even when no descriptors are
    // registered — because the EventRef must exist before state access. This
    // derivation matches the marker that the settle boundary records.
    // Recovery resolves the message with this exact recorded ID.
    let dedup_id = dedup_uuid_for_message(dedup_identity, message.message());
    let event = EventRef::Message { dedup_id };
    let _guard = message.process_scope();
    // Use the receive span so handler spans and `Span::current()` captures nest
    // below it.
    let receive_span = message.span();
    services
        .dispatch(message.key().clone(), event, |context| {
            dispatch(context, message).instrument(receive_span)
        })
        .await;
}

async fn process_timer<T, S, M, P>(
    timer: PendingTimer<S>,
    handler: &T,
    services: Services<'_, S, M>,
    timer_spans: SpanRelation,
    admission: Admission,
) where
    T: EventHandler<Payload = P>,
    S: TriggerStore,
    M: PartitionStateManager<Session: EventSession<Loader: MessageLoader<Payload = P>>>,
    P: Send + Sync + 'static,
{
    if admission == Admission::Abandoned && timer.timer_type() != TimerType::StateRecovery {
        timer.abandon();
        return;
    }
    let Some(firing) = timer.fire().await else {
        return;
    };
    firing.set_dispatch_span(timer_spans);

    if firing.timer_type() == TimerType::StateRecovery {
        firing.commit().await;
        return;
    }

    let _guard = firing.process_scope();
    dispatch_firing(firing, handler, services).await;
}

/// A split returns the fired timer to the single path in a fresh session.
pub(super) async fn process_reload<T, S, M, P>(
    timer: PendingTimer<S>,
    handler: &T,
    services: Services<'_, S, M>,
    spans: SpanRelation,
    limit: usize,
) where
    T: RunHandler<Payload = P> + EventHandler<Payload = P>,
    S: TriggerStore,
    M: PartitionStateManager<Session: EventSession<Loader: MessageLoader<Payload = P>>>,
    P: Send + Sync + 'static,
{
    let key = timer.key().clone();
    if !services.admit_run(&key).await {
        timer.abandon();
        return;
    }
    let Some(firing) = timer.fire().await else {
        return;
    };
    firing.set_dispatch_span(spans);
    let _guard = firing.process_scope();
    let trigger = firing.trigger();
    let event = EventRef::Timer(TimerEventRef::new(
        trigger.timer_type,
        trigger.time,
        trigger.tag,
    ));
    let span = trigger.span();
    let fallback = RetryAlert::default();
    let mut attempt = ReloadRun {
        limit,
        before: None,
        shutdown: services.assignment.subscribe(),
        alert: handler.abort_alert().unwrap_or(&fallback),
    };
    let mut timer = firing;
    loop {
        let replay = services
            .dispatch(key.clone(), event, |context| {
                handler
                    .reload(context, timer, &attempt)
                    .instrument(span.clone())
            })
            .await;
        let single;
        (timer, single) = match replay {
            None => return,
            Some(Replay::Single(timer)) => (timer, true),
            Some(Replay::Retry(timer, bound)) => {
                if bound.is_some() {
                    attempt.before = bound;
                } else {
                    attempt.limit = 1;
                }
                (timer, false)
            }
        };
        if !services.admit_run(&key).await {
            timer.abort().await;
            return;
        }
        if single {
            return dispatch_firing(timer, handler, services).await;
        }
    }
}

async fn dispatch_firing<T, S, M, P>(
    firing: FiringTimer<S>,
    handler: &T,
    services: Services<'_, S, M>,
) where
    T: EventHandler<Payload = P>,
    S: TriggerStore,
    M: PartitionStateManager<Session: EventSession<Loader: MessageLoader<Payload = P>>>,
    P: Send + Sync + 'static,
{
    let trigger = firing.trigger();
    let event = EventRef::Timer(TimerEventRef::new(
        trigger.timer_type,
        trigger.time,
        trigger.tag,
    ));
    let dispatch_span = firing.trigger().span();
    services
        .dispatch(firing.key().clone(), event, |context| {
            handler
                .on_timer(context, firing, DemandType::Normal)
                .instrument(dispatch_span)
        })
        .await;
}

/// Builds a message processing stream with filtering over `records`, which
/// yields the partition's records in offset order.
///
/// Creates a stream that:
/// - Filters out duplicate messages based on offsets
/// - Reserves offsets for processing
/// - Prevents consumer group loops by filtering messages from the same group
/// - Filters messages based on their event type (if filtering is configured)
///
/// Yields [`UncommittedEvent`] items (each wrapping an [`UncommittedMessage`]
/// or a timer) ready for processing.
pub(super) fn build_message_stream<'a, T, P, Q>(
    offsets: &'a OffsetTracker,
    records: Q,
    group_id: &'a str,
    highest_offset_seen: &'a mut i64,
    allowed_events: Option<&'a AhoCorasick>,
) -> impl Stream<Item = UncommittedEvent<T, P>> + use<'a, T, P, Q>
where
    T: TriggerStore,
    P: Send + Sync + 'static + EventType,
    Q: Stream<Item = ConsumerRecord<P>> + 'a,
{
    stream! {
        pin_mut!(records);
        while let Some(record) = records.next().await {
            // Apply filter_rewind - skip messages with offsets we've already processed
            if !filter_rewind(highest_offset_seen, &record).await {
                continue;
            }

            match record {
                ConsumerRecord::Message(message) => {
                    let Some(message) = reserve_offset(offsets, message).await else { continue };
                    let Some(message) = filter_loops(group_id, message).await else { continue };
                    let Some(message) = filter_event_type(allowed_events, message).await else { continue };
                    yield UncommittedEvent::Message(message);
                }
                ConsumerRecord::Excise(message) => {
                    let Some(message) = reserve_offset(offsets, message).await else { continue };
                    let Some(message) = filter_loops(group_id, message).await else { continue };
                    yield UncommittedEvent::Excise(message);
                }
            }
        }
    }
}

/// Filters out messages with offsets we've already processed.
///
/// This prevents processing duplicate messages that might be delivered by
/// Kafka, especially after consumer rebalances.
fn filter_rewind<P>(highest_offset_seen: &mut i64, message: &ConsumerRecord<P>) -> Ready<bool> {
    let partition = message.partition();
    let offset = message.offset();

    // Skip messages with offsets we've already seen
    if offset <= *highest_offset_seen {
        debug_span!(
            parent: message.span(),
            "message.filtered",
            %partition, %offset, reason = "stale"
        )
        .in_scope(|| {
            debug!("filtering stale partition {partition} offset {offset}");
        });

        return ready(false);
    }

    // Update the highest offset seen
    *highest_offset_seen = offset;
    ready(true)
}

/// Reserves an offset for a message and converts it to an uncommitted message.
/// Returns `None` if the reservation failed.
async fn reserve_offset<P: Send + 'static>(
    offsets: &OffsetTracker,
    received: ConsumerMessage<P>,
) -> Option<UncommittedMessage<P>> {
    // Attempt to reserve the offset
    received
        .span()
        .in_scope(|| async {
            match offsets.take(received.offset()).await {
                Ok(uncommitted_offset) => Some(received.into_uncommitted(uncommitted_offset)),
                Err(error) => {
                    error!(
                        topic = %received.topic(),
                        partition = received.partition(),
                        offset = received.offset(),
                        "unable to take uncommitted offset: {error:#}; discarding message"
                    );
                    None
                }
            }
        })
        .await
}

/// Filters out messages produced by the same consumer group to prevent loops.
/// Returns `None` if the message should be filtered out.
async fn filter_loops<P: Send + Sync + 'static>(
    group_id: &str,
    message: UncommittedMessage<P>,
) -> Option<UncommittedMessage<P>> {
    // Check if the message comes from the same source system as our own
    // consumer group
    if message
        .source_system()
        .is_some_and(|source_system| source_system.as_str() == group_id)
    {
        info_span!(
            parent: message.span(),
            "message.filtered",
            reason = "source-system-loop"
        )
        .in_scope(|| {
            debug!("skipping message because source system header matches the group identifier");
        });

        // Commit the message and filter it out
        message.commit().await;
        return None;
    }

    Some(message)
}

/// Filters messages based on their event type if filtering is enabled.
///
/// Only messages with matching event types pass the filter. Excise records
/// always pass because they have no event type.
async fn filter_event_type<P: Send + Sync + 'static + EventType>(
    allowed_events: Option<&AhoCorasick>,
    message: UncommittedMessage<P>,
) -> Option<UncommittedMessage<P>> {
    let event_type = message.payload().event_type();
    let Some(event_type) = event_type else {
        return Some(message);
    };

    // Check if the event type is allowed
    if allowed_events.as_ref().is_some_and(|automaton| {
        let input = Input::new(event_type).anchored(Anchored::Yes);
        automaton.find(input).is_none()
    }) {
        info_span!(
            parent: message.span(),
            "message.filtered",
            reason = "event-type",
            event_type
        )
        .in_scope(|| {
            debug!("skipping message because {event_type} is not an allowed event type");
        });

        // Commit the message and filter it out
        message.commit().await;
        return None;
    }

    Some(message)
}
