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

use opentelemetry::KeyValue;
use opentelemetry::global::meter;
use opentelemetry::metrics::Histogram;
use tracing::{Instrument, debug, debug_span};

use super::ShutdownPhase;
use super::dispatch::{Services, process_event};
use super::keyed::{Rest, Run, RunBuf};
use crate::EventIdentity;
use crate::consumer::event_context::{EventContext, TerminationSignals};
use crate::consumer::message::{ConsumerMessage, UncommittedEvent, UncommittedMessage};
use crate::consumer::middleware::deduplication::DedupIdentity;
use crate::consumer::middleware::run::{
    RunHandler, RunIds, RunMessages, RunOutcome, SplitCause, abandons,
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

/// What the dispatch of a run does after one run attempt.
enum Next<P> {
    /// The rest of the run after a cut.
    Rest(Rest<UncommittedMessage<P>>),
    /// Each message processes again, alone.
    Replay(RunBuf<UncommittedMessage<P>>),
}

/// The messages of a run attempt. When it drops, it releases the span and the
/// buffer permit of its first `released` messages, as the process scope of a
/// single message does. So an unwind or a dropped future releases them too.
struct Release<P> {
    messages: RunBuf<ConsumerMessage<P>>,
    released: usize,
}

impl<P> Drop for Release<P> {
    fn drop(&mut self) {
        for message in self.messages.iter().take(self.released) {
            message.release();
        }
    }
}

/// Processes a run of one key, and then the messages that its cuts and
/// splits leave. `alert` belongs to the partition assignment, per
/// [`log_abandoned`].
pub(crate) async fn process_run<T, S, M, P>(
    mut run: Run<UncommittedMessage<P>>,
    handler: &T,
    services: Services<'_, S, M>,
    identity: DedupIdentity<'_>,
    alert: &RetryAlert,
) where
    T: RunHandler<Payload = P> + EventHandler<Payload = P>,
    S: TriggerStore,
    M: PartitionStateManager<Session: EventSession<Loader: MessageLoader<Payload = P>>>,
    P: Send + Sync + 'static + EventIdentity,
{
    let draining = || *services.shutdown_rx.borrow() >= ShutdownPhase::Draining;
    let replays = loop {
        match process_run_attempt(run, handler, services, identity, alert).await {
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
async fn process_run_attempt<T, S, M, P>(
    run: Run<UncommittedMessage<P>>,
    handler: &T,
    services: Services<'_, S, M>,
    identity: DedupIdentity<'_>,
    alert: &RetryAlert,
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
        let end = <&str>::from(SplitCause::RepeatedId);
        LENGTH.record(calls.messages().len() as u64, &[KeyValue::new("end", end)]);
        log_split(SplitCause::RepeatedId, calls.head().message());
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

    // The stack takes the sources, so this function keeps each message. An
    // abandoned run releases every message.
    let length = calls.messages().len();
    let messages = calls.messages().iter().map(|m| m.message().clone());
    let mut kept = Release {
        messages: messages.collect(),
        released: length,
    };
    // A hand-built span links the run to each message span, which
    // `#[instrument]` cannot express.
    let span = debug_span!("message.run", run.length = length as i64);
    for message in &kept.messages {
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
                    log_abandoned(alert, handler.abort_alert(), &ran);
                }
                // Clear a stale cancel flag before the sources resolve, as
                // settle does.
                context.uncancel();
                match ran {
                    // A run that ended settles one source for each call. The
                    // messages after the calls start a new attempt.
                    RunOutcome::Ended(sources, rest) => {
                        let ended = sources.calls();
                        let settled = settle(handler, context, sources).await;
                        (settled, ended, rest)
                    }
                    RunOutcome::Split(cause, sources, results) => {
                        let settled = split(handler, context, cause, sources, results).await;
                        (settled, 0, None)
                    }
                    RunOutcome::Abandoned(sources, results) => {
                        abandon(handler, context, abort(sources, results)).await;
                        (Settled::Abandoned, 0, None)
                    }
                }
            }
            .instrument(span)
        })
        .await;

    let (released, end) = match (&outcome, &rest) {
        (Settled::Committed, None) => (ended, "complete"),
        (Settled::Committed, Some((cut, _))) => (ended, <&str>::from(cut)),
        (Settled::Split((cause, _)), _) => (0, <&str>::from(cause)),
        (Settled::Abandoned, _) => (length, "abandoned"),
    };
    kept.released = released;
    LENGTH.record(length as u64, &[KeyValue::new("end", end)]);
    debug!(length, released, "Prosody processed a run of messages");
    let head = &kept.messages[0];
    match outcome {
        Settled::Committed => {
            let (cut, rest) = rest?;
            debug!(
                cut = <&str>::from(cut),
                %key,
                topic = %head.topic(),
                partition = head.partition(),
                "Prosody starts the remaining messages of a run as a new attempt"
            );
            Some(Next::Rest(rest))
        }
        Settled::Split((cause, mut messages)) => {
            log_split(cause, head);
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

/// Logs the terminal error that abandoned a run. The first message abort of
/// the partition assignment logs at error, and a later one at warn. A retry
/// layer's `aborts` alert, if any, counts the aborts, per
/// [`RunHandler::abort_alert`]. In a stack with no retry layer, `fallback`
/// counts them.
fn log_abandoned<P, O, E: ClassifyError + Error>(
    fallback: &RetryAlert,
    aborts: Option<&RetryAlert>,
    ran: &RunOutcome<P, O, E>,
) {
    let RunOutcome::Abandoned(sources, results) = ran else {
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
        aborts.unwrap_or(fallback).once(),
        topic = %message.topic(),
        partition = message.partition(),
        key = %message.key(),
        offset = message.offset(),
        "Prosody cannot process this message of a run: {error:#}. A retry cannot fix this error, \
         so Prosody commits no later offsets for this partition. Fix the cause, then restart the \
         consumer."
    );
}

/// Logs why the run of `head` split, at debug.
fn log_split<P>(cause: SplitCause, head: &ConsumerMessage<P>) {
    let (key, topic, partition) = (head.key(), head.topic(), head.partition());
    debug!(
        ?cause,
        %key,
        %topic,
        partition,
        "Prosody processes each message of a run again, alone"
    );
}

#[cfg(test)]
pub(crate) mod tests;
