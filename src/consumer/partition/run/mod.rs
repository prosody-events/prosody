//! Dispatch of a run: one session for the run, and the replay of its
//! messages.
//!
//! A run gets one keyed-state session under the head's dedup id, and one
//! context for all of its calls. A cut starts the rest of the run as a new
//! run, or as a single message. A split replays each message alone, in offset
//! order, through the single-event path. A drain drops the rest of a cut and
//! the replays of a split, as the key manager drops its queue.

use std::error::Error;
use std::sync::LazyLock;
use std::sync::atomic::{AtomicBool, Ordering};

use opentelemetry::KeyValue;
use opentelemetry::global::meter;
use opentelemetry::metrics::Histogram;
use tracing::{Instrument, debug, debug_span, warn};

use super::ShutdownPhase;
use super::dispatch::{Services, process_event};
use super::keyed::{Rest, Run};
use crate::EventIdentity;
use crate::consumer::event_context::{EventContext, TerminationSignals};
use crate::consumer::message::{ConsumerMessage, UncommittedEvent, UncommittedMessage};
use crate::consumer::middleware::deduplication::DedupIdentity;
use crate::consumer::middleware::run::{
    Ran, RunHandler, RunIds, RunMessages, SplitCause, abandons,
};
use crate::consumer::middleware::{Settled, abandon, abort, settle, split};
use crate::consumer::{EventHandler, Keyed, Uncommitted};
use crate::error::{ClassifyError, RetryAlert, log_at};
use crate::loader::MessageLoader;
use crate::otel::SpanRelation;
use crate::state::EventRef;
use crate::state::manager::{Admission, PartitionStateManager};
use crate::state::session::EventSession;
use crate::timers::store::TriggerStore;

/// The length of each run, by how the run ended. The `end` attribute names
/// the cut or the split cause.
static LENGTH: LazyLock<Histogram<u64>> = LazyLock::new(|| {
    meter("prosody")
        .u64_histogram("prosody.run.length")
        .with_description("Messages in each run of one key, by how the run ended")
        .build()
});

/// The run alerts of one partition assignment. Each fires at its higher
/// level once, and a repeat logs lower.
#[derive(Debug, Default)]
pub(crate) struct Alerts {
    /// Whether a refused mid-handler commit logged.
    refused: AtomicBool,
    /// The alert of a run that a terminal error abandons, in a stack with no
    /// retry layer. A retry layer owns the alert of the partition's message
    /// aborts, per [`RunHandler::abort_alert`].
    aborts: RetryAlert,
}

/// What the dispatch of a run does after one run attempt.
enum Next<P> {
    /// The rest of the run after a cut.
    Rest(Rest<UncommittedMessage<P>>),
    /// Each message processes again, alone.
    Replay(Vec<UncommittedMessage<P>>),
}

/// Processes a run of one key, and then the messages that its cuts and
/// splits leave. `alerts` belong to the partition assignment.
pub(crate) async fn process_run<T, S, M, P>(
    mut run: Run<UncommittedMessage<P>>,
    handler: &T,
    services: Services<'_, S, M>,
    identity: DedupIdentity<'_>,
    alerts: &Alerts,
) where
    T: RunHandler<Payload = P> + EventHandler<Payload = P>,
    S: TriggerStore,
    M: PartitionStateManager<Session: EventSession<Loader: MessageLoader<Payload = P>>>,
    P: Send + Sync + 'static + EventIdentity,
{
    let draining = || *services.shutdown_rx.borrow() >= ShutdownPhase::Draining;
    let replays = loop {
        match run_once(run, handler, services, identity, alerts).await {
            None => return,
            Some(_) if draining() => return,
            Some(Next::Rest(Rest::Run(rest))) => run = rest,
            Some(Next::Rest(Rest::One(message))) => {
                return replay(message, handler, services, identity).await;
            }
            Some(Next::Replay(messages)) => break messages,
        }
    };
    for message in replays {
        if draining() {
            return;
        }
        replay(message, handler, services, identity).await;
    }
}

/// Processes `message` alone, on the single-event path.
async fn replay<T, S, M, P>(
    message: UncommittedMessage<P>,
    handler: &T,
    services: Services<'_, S, M>,
    identity: DedupIdentity<'_>,
) where
    T: EventHandler<Payload = P>,
    S: TriggerStore,
    M: PartitionStateManager<Session: EventSession<Loader: MessageLoader<Payload = P>>>,
    P: Send + Sync + 'static + EventIdentity,
{
    process_event(
        UncommittedEvent::Message(message),
        handler,
        services,
        identity,
        SpanRelation::default(),
    )
    .await;
}

/// Processes one run attempt, and returns what the dispatch does next.
async fn run_once<T, S, M, P>(
    run: Run<UncommittedMessage<P>>,
    handler: &T,
    services: Services<'_, S, M>,
    identity: DedupIdentity<'_>,
    alerts: &Alerts,
) -> Option<Next<P>>
where
    T: RunHandler<Payload = P> + EventHandler<Payload = P>,
    S: TriggerStore,
    M: PartitionStateManager<Session: EventSession<Loader: MessageLoader<Payload = P>>>,
    P: Send + Sync + 'static + EventIdentity,
{
    let calls = RunMessages::new(run, identity, services.shutdown_rx.clone());
    let key = calls.key().clone();
    if repeats(calls.ids()) {
        debug!(%key, "Prosody processes each message of a run alone, because two messages of \
               the run have the same ID");
        LENGTH.record(
            calls.messages().len() as u64,
            &[KeyValue::new("end", "repeated")],
        );
        return Some(Next::Replay(calls.into_sources()));
    }
    let admission = services
        .state_manager
        .admit(key.clone(), services.timer_manager, services.shutdown_rx)
        .await;
    if admission == Admission::Abandoned {
        for message in calls.into_sources() {
            message.abort().await;
        }
        return None;
    }

    // The stack takes the sources, so keep each message to release it.
    let messages: Vec<_> = calls
        .messages()
        .iter()
        .map(|m| m.message().clone())
        .collect();
    let length = messages.len();
    let span = debug_span!("message.run", run.length = length as i64);
    for message in &messages {
        span.follows_from(message.span().id());
    }
    let event = EventRef::Message {
        dedup_id: calls.ids().head(),
    };
    let (outcome, ended, rest) = services
        .dispatch(key.clone(), event, |context| {
            async {
                let ran = RunHandler::on_run(handler, context.clone(), calls).await;
                if !context.is_shutdown() {
                    alerts.abandoned(handler.abort_alert(), &ran);
                }
                // Clear a stale cancel flag before the sources resolve, as
                // settle does.
                context.uncancel();
                match ran {
                    // A run that ended settles one source for each call. The
                    // messages after the calls start a new attempt.
                    Ran::Ended(sources, rest) => {
                        let ended = sources.rest.len() + 1;
                        let settled = settle(handler, context, sources).await;
                        (settled, ended, rest)
                    }
                    Ran::Split(cause, sources, results) => {
                        let settled = split(handler, context, cause, sources, results).await;
                        (settled, 0, None)
                    }
                    Ran::Abandoned(sources, results) => {
                        abandon(handler, context, abort(sources, results)).await;
                        (Settled::Abandoned, 0, None)
                    }
                }
            }
            .instrument(span)
        })
        .await;

    let (settled, end) = match (&outcome, &rest) {
        (Settled::Committed, None) => (ended, "settled"),
        (Settled::Committed, Some((cut, _))) => (ended, cut.into()),
        (Settled::Split((cause, _)), _) => (0, cause.into()),
        (Settled::Abandoned, _) => (length, "abandoned"),
    };
    for message in messages.iter().take(settled) {
        message.release();
    }
    LENGTH.record(length as u64, &[KeyValue::new("end", end)]);
    debug!(length, settled, "Prosody processed a run of messages");
    let head = &messages[0];
    match outcome {
        Settled::Committed => {
            let (cut, rest) = rest?;
            debug!(
                cut = <&str>::from(cut),
                %key,
                topic = %head.topic(),
                partition = head.partition(),
                "Prosody starts the rest of a cut run as a new attempt"
            );
            Some(Next::Rest(rest))
        }
        Settled::Split((cause, mut messages)) => {
            alerts.split(cause, head);
            let rest = rest.into_iter().flat_map(|(_, rest)| rest.into_messages());
            messages.extend(rest);
            Some(Next::Replay(messages))
        }
        Settled::Abandoned => {
            for message in rest.into_iter().flat_map(|(_, rest)| rest.into_messages()) {
                message.abort().await;
            }
            None
        }
    }
}

/// Whether two ids of `ids` are equal. A run holds at most 128 ids, so the
/// pairwise check costs at most 8128 comparisons and allocates nothing.
fn repeats(ids: &RunIds) -> bool {
    ids.iter()
        .enumerate()
        .any(|(index, id)| ids.iter().skip(index + 1).any(|other| other == id))
}

impl Alerts {
    /// Logs why the run of `head` split. The first refused commit of the
    /// partition assignment logs at warn.
    fn split<P>(&self, cause: SplitCause, head: &ConsumerMessage<P>) {
        let (key, topic, partition) = (head.key(), head.topic(), head.partition());
        if cause == SplitCause::Commit && !self.refused.swap(true, Ordering::Relaxed) {
            warn!(
                %key,
                %topic,
                partition,
                "A handler called commit() or rollback() while its key processed a run of \
                 messages. Prosody processes each message of the run again, alone, where these \
                 calls work. To avoid the extra work, set max_run_length to 1 for this consumer."
            );
            return;
        }
        debug!(
            ?cause,
            %key,
            %topic,
            partition,
            "Prosody processes each message of a run again, alone"
        );
    }

    /// Logs the terminal error that abandoned a run. The first message abort
    /// of the partition assignment logs at error, and a later one at warn. A
    /// retry layer's `aborts` alert, if any, counts the aborts.
    fn abandoned<P, O, E: ClassifyError + Error>(
        &self,
        aborts: Option<&RetryAlert>,
        ran: &Ran<P, O, E>,
    ) {
        let Ran::Abandoned(sources, results) = ran else {
            return;
        };
        let Some((message, Err(error))) = sources
            .iter()
            .zip(results)
            .find(|(_, result)| abandons(result))
        else {
            return;
        };
        log_at!(
            aborts.unwrap_or(&self.aborts).once(),
            topic = %message.topic(),
            partition = message.partition(),
            key = %message.key(),
            offset = message.offset(),
            "Prosody cannot process this message of a run: {error:#}. A retry cannot fix this \
             error, so Prosody commits no later offsets for this partition. Fix the cause, then \
             restart the consumer."
        );
    }
}

#[cfg(test)]
pub(crate) mod tests;
