//! Dispatch of a run: one session for the run, and the replay of its
//! messages.
//!
//! A run gets one keyed-state session under the head's dedup id, and one
//! context for all of its calls. A cut starts the rest of the run as a new
//! run, or as a single message. A split replays each message alone, in offset
//! order, through the single-event path. A drain drops the rest of a cut and
//! the replays of a split, as the key manager drops its queue.

use std::sync::LazyLock;
use std::sync::atomic::{AtomicBool, Ordering};

use opentelemetry::KeyValue;
use opentelemetry::global::meter;
use opentelemetry::metrics::Histogram;
use tokio::sync::watch;
use tracing::{Instrument, debug, debug_span, warn};

use super::ShutdownPhase;
use super::dispatch::{Services, guarded_dispatch, mark_queued, process_record};
use super::keyed::{Arrival, Rest, Run};
use crate::EventIdentity;
use crate::consumer::event_context::PartitionEventContext;
use crate::consumer::message::{ConsumerMessage, UncommittedMessage};
use crate::consumer::middleware::deduplication::{DedupIdentity, dedup_uuid_for_message};
use crate::consumer::middleware::run::{RunHandler, RunIds, RunMessages, SplitCause};
use crate::consumer::middleware::{RunOutcome, settle_run};
use crate::consumer::{DemandType, EventHandler, Keyed, Uncommitted};
use crate::loader::MessageLoader;
use crate::state::EventRef;
use crate::state::manager::{Admission, PartitionStateManager};
use crate::state::marker::RunList;
use crate::state::session::{EventSession, TerminationWatch};
use crate::timers::store::TriggerStore;

/// The length of each run, by how the run ended.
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
    Replay(Vec<UncommittedMessage<P>>),
}

/// Processes a run of one key, and then the messages that its cuts and
/// splits leave. `refused` tells whether this partition assignment logged a
/// refused commit.
pub(crate) async fn process_run<T, S, M, P>(
    mut run: Run<UncommittedMessage<P>>,
    handler: &T,
    services: Services<'_, S, M>,
    identity: DedupIdentity<'_>,
    refused: &AtomicBool,
) where
    T: RunHandler<Payload = P> + EventHandler<Payload = P>,
    S: TriggerStore,
    M: PartitionStateManager<Session: EventSession<Loader: MessageLoader<Payload = P>>>,
    P: Send + Sync + 'static + EventIdentity,
{
    let draining = || *services.shutdown_rx.borrow() >= ShutdownPhase::Draining;
    let replays = loop {
        match run_once(run, handler, services, identity, refused).await {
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

/// Processes `message` alone, after the admission of its key.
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
    let admission = admit(&message, services).await;
    let dispatch =
        |context, message| EventHandler::on_message(handler, context, message, DemandType::Normal);
    process_record(
        message,
        dispatch,
        services,
        identity,
        admission,
        Arrival::Queued,
    )
    .await;
}

/// Admits the key of `message` before its next dispatch.
async fn admit<S, M, P>(message: &UncommittedMessage<P>, services: Services<'_, S, M>) -> Admission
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
        .admit(message.key().clone(), timer_manager, shutdown_rx)
        .await
}

/// Processes one run attempt, and returns what the dispatch does next.
async fn run_once<T, S, M, P>(
    run: Run<UncommittedMessage<P>>,
    handler: &T,
    services: Services<'_, S, M>,
    identity: DedupIdentity<'_>,
    refused: &AtomicBool,
) -> Option<Next<P>>
where
    T: RunHandler<Payload = P> + EventHandler<Payload = P>,
    S: TriggerStore,
    M: PartitionStateManager<Session: EventSession<Loader: MessageLoader<Payload = P>>>,
    P: Send + Sync + 'static + EventIdentity,
{
    let messages = run.into_messages();
    let head = messages.first()?;
    let id = |message: &UncommittedMessage<P>| dedup_uuid_for_message(identity, message.message());
    let dedup_id = id(head);
    let ids = RunIds::new(dedup_id, RunList::new(messages[1..].iter().map(id)));
    if repeats(&ids) {
        debug!(key = %head.key(), "Prosody processes each message of a run alone, because two \
               messages of the run have the same ID");
        return Some(Next::Replay(messages));
    }
    if admit(head, services).await == Admission::Abandoned {
        for message in messages {
            message.abort().await;
        }
        return None;
    }

    let Services {
        shutdown_rx,
        timer_manager,
        state_manager,
    } = services;
    let (key, length) = (head.key().clone(), messages.len());
    let span = debug_span!("message.run", run.length = length as i64);
    for message in &messages {
        span.follows_from(message.span().id());
    }
    let (cancel_tx, cancel_rx) = watch::channel(false);
    let event = EventRef::Message { dedup_id };
    let watch = TerminationWatch::new(shutdown_rx.clone(), cancel_rx.clone());
    let scope = state_manager.session(key.clone(), event, watch);
    mark_queued(&scope.handle(), Arrival::Queued);
    let context = PartitionEventContext::new(
        key.clone(),
        shutdown_rx.clone(),
        (cancel_tx, cancel_rx),
        timer_manager.clone(),
        scope.handle(),
    );
    let cloned_context = context.clone();
    let calls = messages
        .iter()
        .map(|message| message.message().clone())
        .collect();
    let run = RunMessages::new(key, calls, ids, shutdown_rx.clone());

    let dispatch = async {
        let ran = RunHandler::on_run(handler, context.clone(), &run).await;
        settle_run(handler, context, run.ids(), messages, ran).await
    };
    let outcome = guarded_dispatch(&scope, dispatch.instrument(span)).await;
    cloned_context.invalidate();

    let (settled, end) = match &outcome {
        RunOutcome::Settled => (length, "settled"),
        RunOutcome::Cut(_, rest) => (length - rest.len(), "cut"),
        RunOutcome::Split(..) => (0, "split"),
        RunOutcome::Abandoned => (length, "abandoned"),
    };
    for message in &run.messages()[..settled] {
        message.release();
    }
    LENGTH.record(length as u64, &[KeyValue::new("end", end)]);
    debug!(length, settled, "Prosody processed a run of messages");
    let head = &run.messages()[0];
    match outcome {
        RunOutcome::Settled | RunOutcome::Abandoned => None,
        RunOutcome::Cut(cut, rest) => {
            debug!(
                ?cut,
                key = %head.key(),
                topic = %head.topic(),
                partition = head.partition(),
                "Prosody starts the rest of a cut run as a new attempt"
            );
            Run::rest(rest).map(Next::Rest)
        }
        RunOutcome::Split(cause, messages) => {
            log_split(cause, head, refused);
            Some(Next::Replay(messages))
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

/// Logs why the run of `head` split. The first refused commit of the
/// partition assignment logs at warn, and `refused` records it.
fn log_split<P>(cause: SplitCause, head: &ConsumerMessage<P>, refused: &AtomicBool) {
    let (key, topic, partition) = (head.key(), head.topic(), head.partition());
    if cause == SplitCause::Commit && !refused.swap(true, Ordering::Relaxed) {
        warn!(
            %key,
            %topic,
            partition,
            "A handler called commit() or rollback() while its key processed a run of messages. \
             Prosody processes each message of the run again, alone, where these calls work. To \
             avoid the extra work, set max_run_length to 1 for this consumer."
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

#[cfg(test)]
mod tests;
