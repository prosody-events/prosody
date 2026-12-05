//! Dispatch of a run: one session for the run, and the replay of its
//! messages.
//!
//! A run gets one keyed-state session under the head's dedup id, and one
//! context for all of its calls. A cut starts the rest of the run as a new
//! run, or as a single message. A split replays each message alone, in offset
//! order, through the single-event path.

use std::sync::atomic::{AtomicBool, Ordering};

use tokio::sync::watch;
use tracing::{Instrument, debug, debug_span, warn};

use super::dispatch::{Services, guarded_dispatch, mark_queued, process_record};
use super::keyed::{Arrival, Rest, Run};
use crate::consumer::event_context::PartitionEventContext;
use crate::consumer::message::UncommittedMessage;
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
use crate::{EventIdentity, ProcessScope};

/// Whether this process logged a refused mid-handler commit in a run.
static COMMIT_REFUSED: AtomicBool = AtomicBool::new(false);

/// What the dispatch of a run does after one run attempt.
enum Next<P> {
    /// The rest of the run after a cut.
    Rest(Rest<UncommittedMessage<P>>),
    /// Each message processes again, alone.
    Replay(Vec<UncommittedMessage<P>>),
}

/// Processes a run of one key, and then the messages that its cuts and
/// splits leave.
pub(crate) async fn process_run<T, S, M, P>(
    run: Run<UncommittedMessage<P>>,
    handler: &T,
    services: Services<'_, S, M>,
    identity: DedupIdentity<'_>,
) where
    T: RunHandler<Payload = P> + EventHandler<Payload = P>,
    S: TriggerStore,
    M: PartitionStateManager<Session: EventSession<Loader: MessageLoader<Payload = P>>>,
    P: Send + Sync + 'static + EventIdentity,
{
    let mut next = Next::Rest(Rest::Run(run));
    loop {
        let replay = match next {
            Next::Rest(Rest::Run(run)) => match run_once(run, handler, services, identity).await {
                Some(after) => {
                    next = after;
                    continue;
                }
                None => return,
            },
            Next::Rest(Rest::One(message)) => vec![message],
            Next::Replay(messages) => messages,
        };
        for message in replay {
            let admission = admit(&message, services).await;
            let dispatch = |context, message| {
                EventHandler::on_message(handler, context, message, DemandType::Normal)
            };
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
        return;
    }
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
) -> Option<Next<P>>
where
    T: RunHandler<Payload = P> + EventHandler<Payload = P>,
    S: TriggerStore,
    M: PartitionStateManager<Session: EventSession<Loader: MessageLoader<Payload = P>>>,
    P: Send + Sync + 'static + EventIdentity,
{
    let messages = run.into_messages();
    let head = messages.first()?;
    if admit(head, services).await == Admission::Abandoned {
        for message in messages {
            message.abort().await;
        }
        return None;
    }

    let id = |message: &UncommittedMessage<P>| dedup_uuid_for_message(identity, message.message());
    let dedup_id = id(head);
    let ids = RunIds::new(dedup_id, RunList::new(messages[1..].iter().map(id)));
    if repeats(&ids) {
        debug!(key = %head.key(), "Prosody processes each message of a run alone, because two \
               messages of the run have the same ID");
        return Some(Next::Replay(messages));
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
        key,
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
    let run = RunMessages::new(calls, ids, shutdown_rx.clone());

    let mut outcome = None;
    let dispatch = async {
        let ran = RunHandler::on_run(handler, context.clone(), &run).await;
        outcome = Some(settle_run(handler, context, run.ids(), messages, ran).await);
    };
    guarded_dispatch(&scope, dispatch.instrument(span)).await;
    cloned_context.invalidate();

    let settled = match &outcome {
        Some(RunOutcome::Settled | RunOutcome::Abandoned) | None => length,
        Some(RunOutcome::Cut(rest)) => length - rest.len(),
        Some(RunOutcome::Split(..)) => 0,
    };
    for message in &run.messages()[..settled] {
        drop(message.process_scope());
    }
    debug!(length, settled, "Prosody processed a run of messages");
    match outcome? {
        RunOutcome::Settled | RunOutcome::Abandoned => None,
        RunOutcome::Cut(rest) => Run::rest(rest).map(Next::Rest),
        RunOutcome::Split(cause, messages) => {
            log_split(cause);
            Some(Next::Replay(messages))
        }
    }
}

/// Whether two ids of `ids` are equal. A run holds at most 128 ids, so the
/// pairwise check costs no allocation.
fn repeats(ids: &RunIds) -> bool {
    ids.iter()
        .enumerate()
        .any(|(index, id)| ids.iter().skip(index + 1).any(|other| other == id))
}

/// Logs why a run split.
fn log_split(cause: SplitCause) {
    if cause == SplitCause::Commit && !COMMIT_REFUSED.swap(true, Ordering::Relaxed) {
        warn!(
            "A handler called commit() or rollback() while its key processed a run of messages. \
             Prosody processes each message of the run again, alone, where these calls work. To \
             avoid the extra work, set max_run_length to 1 for this consumer."
        );
        return;
    }
    debug!(
        ?cause,
        "Prosody processes each message of a run again, alone"
    );
}

#[cfg(test)]
mod tests;
