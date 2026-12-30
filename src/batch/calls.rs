//! The leaf handler's part in a run: each call, the discard of a failed call,
//! the end, and the cleanup of a run that does not end. The end finds the
//! gate that the calls kept open, and it flushes their work once.

use super::Flushed;
use super::attempt::{AttemptCleanup, answer_and_abort, finish, serve};
use super::context::HoldingContext;
use super::error::AttemptError;
use super::held::Outbox;
use super::tables::Tables;
use crate::consumer::event_context::EventContext;
use crate::state::descriptor::Registered;
use crate::state::marker::LaterIds;
use crate::state::session::LifecycleAccess;
use crate::state::session::sealed::StateLifecycle;
use std::time::Duration;

/// Shows that the leaf removed all work of a failed call of a run, and kept
/// the work of the calls before it. Only [`discard_call`] makes it.
pub(crate) struct CallDiscarded(());

/// One call of a run. The first call opens the attempt gate. Every call leaves
/// it open. The batch work, sends, and timer changes of each call then wait
/// for the end of the run. A failed call leaves its objects for the run's
/// abort.
///
/// A commit in the call flushes as in a single attempt, and retires the
/// objects that it flushed. A failed flush fails the call. A call that its
/// held work refused also fails, when its handler ignored the refusal. The
/// fold then discards it, so the calls before it settle.
///
/// After each call, a current object at a limit or above cuts the run. A run
/// passes a limit by the work of one call at most.
pub(crate) async fn run_call<T, O, C, Out, E, F, K>(
    tables: &T,
    outbox: &O,
    context: C,
    reply_floor: Option<Duration>,
    call: K,
) -> Result<Flushed<Out, T::Objects>, AttemptError<E, Out, T::Error>>
where
    T: Tables,
    O: Outbox<C::Payload>,
    C: EventContext,
    F: Future<Output = Result<Out, E>>,
    K: FnOnce(HoldingContext<C, O>) -> F,
{
    let Ok(session) = context.state(Registered::new(LifecycleAccess)) else {
        return call(HoldingContext::new(context.clone(), outbox.clone(), None))
            .await
            .map(|output| Flushed::new(output, T::Objects::default()))
            .map_err(AttemptError::Handler);
    };
    let view = session.attempt_view();
    let (result, failed) = serve(tables, &context, &session, outbox, call).await;
    let output = result.map_err(|error| AttemptError::handler(error, failed.as_ref()))?;
    if let Some(failure) = failed.or_else(|| view.gate().refusal()) {
        // Only a deferred head can retire without a replay after a failed call.
        if let Some(floor) = reply_floor
            && !view.run_view().writes_call_layer()
        {
            let cleanup = AttemptCleanup::new(view.gate(), tables);
            answer_and_abort(cleanup, &context, outbox, floor).await;
        }
        return Err(AttemptError::Phase { output, failure });
    }

    // The gate mutex ends before the slots lock.
    let gate = view.run_view();
    let (used, calls) = gate.end_call();
    if let Some(used) = used
        && tables.at_limit(used, calls).await
    {
        gate.reach_limit();
    }
    Ok(Flushed::new(output, T::Objects::default()))
}

/// Discards the call of a run that returned last, after it failed: its held
/// sends, answers, and timer calls, and its keyed-state call layer. The leaf
/// can discard the call only when no current batch object holds its work and
/// no commit of the attempt failed. A batch object has no undo for one call.
/// Returns `None`, and discards nothing, when it cannot.
pub(crate) async fn discard_call<C: EventContext>(context: &C) -> Option<CallDiscarded> {
    let Ok(session) = context.state(Registered::new(LifecycleAccess)) else {
        return None;
    };
    if !session.attempt_view().gate().discard_call() {
        return None;
    }
    session.discard_call().await;
    Some(CallDiscarded(()))
}

/// Ends a run whose first call returned `output`: flushes the held work of
/// every call once, and stages keyed state with `list`. The end never opens
/// the gate. `join` is whether its objects may join groups.
pub(crate) async fn end_run<T, O, C, Out, E>(
    tables: &T,
    outbox: &O,
    floor: Duration,
    join: bool,
    context: C,
    list: LaterIds,
    output: Out,
) -> Result<Flushed<Out, T::Objects>, AttemptError<E, Out, T::Error>>
where
    T: Tables,
    O: Outbox<C::Payload>,
    C: EventContext,
{
    let Ok(session) = context.state(Registered::new(LifecycleAccess)) else {
        return Ok(Flushed::new(output, T::Objects::default()));
    };
    let cleanup = AttemptCleanup::new(session.attempt_view().gate(), tables);
    finish(cleanup, output, join, &context, outbox, floor, list).await
}

/// Aborts each current object of a run that splits before its end, drops
/// the objects that its commits retired, and empties its slots.
pub(crate) async fn abort_run<T: Tables, C: EventContext>(tables: &T, context: &C) {
    let Ok(session) = context.state(Registered::new(LifecycleAccess)) else {
        return;
    };
    let mut cleanup = AttemptCleanup::new(session.attempt_view().gate(), tables);
    let (held, ..) = cleanup.take_attempt().await;
    T::abort(held).await;
}

/// Closes the gate of a run whose future dropped, and empties its slots.
pub(crate) fn clear_run<T: Tables, C: EventContext>(tables: &T, context: &C) {
    if let Ok(session) = context.state(Registered::new(LifecycleAccess)) {
        drop(AttemptCleanup::new(session.attempt_view().gate(), tables));
    }
}
