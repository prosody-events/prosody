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
use tokio::sync::watch;
use tracing::{Instrument, debug, debug_span, warn};

use super::ShutdownPhase;
use super::dispatch::{Services, guarded_dispatch, process_event};
use super::keyed::{Arrival, Rest, Run};
use crate::consumer::event_context::{PartitionEventContext, TerminationSignals};
use crate::consumer::message::{ConsumerMessage, UncommittedEvent, UncommittedMessage};
use crate::consumer::middleware::deduplication::DedupIdentity;
use crate::consumer::middleware::run::{
    Ran, RunHandler, RunIds, RunMessages, SplitCause, abandons,
};
use crate::consumer::middleware::{RunOutcome, settle_run};
use crate::consumer::{EventHandler, Keyed, Uncommitted};
use crate::error::{ClassifyError, RetryAlert, log_at};
use crate::loader::MessageLoader;
use crate::otel::SpanRelation;
use crate::state::EventRef;
use crate::state::manager::{Admission, PartitionStateManager};
use crate::state::session::sealed::StateLifecycle;
use crate::state::session::{EventSession, TerminationWatch};
use crate::timers::store::TriggerStore;
use crate::{EventIdentity, Key};

/// The length of each run, by how the run ended.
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
            // A drain drops the rest of the work, as the key manager drops its
            // queue.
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
        Arrival::Queued,
        handler,
        services,
        identity,
        SpanRelation::default(),
    )
    .await;
}

/// Admits `key` before its next dispatch.
async fn admit<S, M>(key: &Key, services: Services<'_, S, M>) -> Admission
where
    S: TriggerStore,
    M: PartitionStateManager,
{
    let Services {
        shutdown_rx,
        timer_manager,
        state_manager,
    } = services;
    state_manager
        .admit(key.clone(), timer_manager, shutdown_rx)
        .await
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
    let Services {
        shutdown_rx,
        timer_manager,
        state_manager,
    } = services;
    let calls = RunMessages::new(&run, identity, shutdown_rx.clone());
    let key = calls.key();
    if repeats(calls.ids()) {
        debug!(%key, "Prosody processes each message of a run alone, because two messages of \
               the run have the same ID");
        return Some(Next::Replay(run.into_messages()));
    }
    if admit(key, services).await == Admission::Abandoned {
        for message in run.into_messages() {
            message.abort().await;
        }
        return None;
    }

    let length = calls.messages().len();
    let span = debug_span!("message.run", run.length = length as i64);
    for message in calls.messages() {
        span.follows_from(message.span().id());
    }
    let (cancel_tx, cancel_rx) = watch::channel(false);
    let event = EventRef::Message {
        dedup_id: calls.ids().head(),
    };
    let watch = TerminationWatch::new(shutdown_rx.clone(), cancel_rx.clone());
    let scope = state_manager.session(key.clone(), event, watch);
    let session = scope.handle();
    session.holds().mark_queued();
    session.holds().run_gate().open_run();
    let context = PartitionEventContext::new(
        key.clone(),
        shutdown_rx.clone(),
        (cancel_tx, cancel_rx),
        timer_manager.clone(),
        scope.handle(),
    );
    let cloned_context = context.clone();

    let dispatch = async {
        let ran = RunHandler::on_run(handler, context.clone(), &calls).await;
        if !context.is_shutdown() {
            alerts.abandoned(handler.abort_alert(), &calls, &ran);
        }
        // A run that ended settles one source for each call. The messages
        // after the calls start a new attempt.
        let (guards, rest) = match ran.ended() {
            Some((count, cut)) => {
                let (guards, rest) = run.cut(count);
                (guards, rest.map(|rest| (cut, rest)))
            }
            None => (run.into_messages(), None),
        };
        let settled = guards.len();
        let outcome = settle_run(handler, context, calls.ids(), guards, ran).await;
        (outcome, settled, rest)
    };
    let (outcome, settled, rest) = guarded_dispatch(&scope, dispatch.instrument(span)).await;
    cloned_context.invalidate();

    let (settled, end) = match (&outcome, &rest) {
        (RunOutcome::Settled, None) => (settled, "settled"),
        (RunOutcome::Settled, Some(_)) => (settled, "cut"),
        (RunOutcome::Split(..), _) => (0, "split"),
        (RunOutcome::Abandoned, _) => (length, "abandoned"),
    };
    for message in &calls.messages()[..settled] {
        message.release();
    }
    LENGTH.record(length as u64, &[KeyValue::new("end", end)]);
    debug!(length, settled, "Prosody processed a run of messages");
    let head = calls.head();
    match outcome {
        RunOutcome::Settled => {
            let (cut, rest) = rest?;
            debug!(
                ?cut,
                %key,
                topic = %head.topic(),
                partition = head.partition(),
                "Prosody starts the rest of a cut run as a new attempt"
            );
            Some(Next::Rest(rest))
        }
        RunOutcome::Split(cause, mut messages) => {
            alerts.split(cause, head);
            let rest = rest.into_iter().flat_map(|(_, rest)| rest.into_messages());
            messages.extend(rest);
            Some(Next::Replay(messages))
        }
        RunOutcome::Abandoned => {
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

    /// Logs the terminal error that abandoned a run of `calls`. The first
    /// message abort of the partition assignment logs at error, and a later
    /// one at warn. A retry layer's `aborts` alert, if any, counts the aborts.
    fn abandoned<P, O, E: ClassifyError + Error>(
        &self,
        aborts: Option<&RetryAlert>,
        calls: &RunMessages<P>,
        ran: &Ran<O, E>,
    ) {
        let Ran::Abandoned(results) = ran else {
            return;
        };
        let Some((message, Err(error))) = calls
            .messages()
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
