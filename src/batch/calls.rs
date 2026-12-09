//! The leaf handler's part in a run: each call, the end, and the cleanup of a
//! run that does not end. The end finds the gate that the calls kept open, and
//! it flushes their work once.

use super::Flushed;
use super::attempt::{AttemptCleanup, finish, serve};
use super::context::HoldingContext;
use super::error::{AttemptError, PhaseFailure};
use super::held::Outbox;
use super::tables::Tables;
use crate::consumer::event_context::EventContext;
use crate::state::descriptor::Registered;
use crate::state::marker::LaterIds;
use crate::state::session::LifecycleAccess;
use crate::state::session::sealed::StateLifecycle;
use std::pin::pin;
use std::time::Duration;

/// One call of a run. The first call opens the attempt gate. Every call leaves
/// it open. The batch work, sends, and timer changes of each call then wait
/// for the end of the run. A failed call leaves its objects for the run's
/// abort. A guard that is still alive when the call returns fails the call.
///
/// A commit in the call flushes as in a single attempt. A failed flush fails
/// the call.
///
/// After each call, an object with work at its limit or above cuts the run.
/// A run passes the limit by the work of one call at most.
pub(crate) async fn run_call<T, O, C, Out, E, F, K>(
    tables: &T,
    outbox: &O,
    context: C,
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
    let live = view.gate().start_call(tables).await;
    let holding = HoldingContext::new(context.clone(), outbox.clone(), Some(live.scope()));
    let (result, failed) = serve(live, tables, &context, outbox, pin!(call(holding))).await;
    let output = result.map_err(AttemptError::Handler)?;
    if let Some(failure) = failed {
        return Err(AttemptError::Phase { output, failure });
    }

    // The slots lock under the gate mutex. The size of each object is read
    // after the lock ends.
    let gate = view.run_view();
    let ((held, guard_alive), calls) = gate.end_call(tables);
    if let Some(batch) = guard_alive {
        let failure = PhaseFailure::GuardAlive { batch };
        return Err(AttemptError::Phase { output, failure });
    }
    if T::at_limit(&held, calls) {
        gate.reach_limit();
    }
    Ok(Flushed::new(output, T::Objects::default()))
}

/// Ends a run whose first call returned `output`: flushes the held work of
/// every call once, and stages keyed state with `list`. The end never opens
/// the gate. `join` is whether its objects may join mergers.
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

/// Aborts each object of a run that splits before its end, and empties its
/// slots.
pub(crate) async fn abort_run<T: Tables, C: EventContext>(tables: &T, context: &C) {
    let Ok(session) = context.state(Registered::new(LifecycleAccess)) else {
        return;
    };
    let (held, ..) = AttemptCleanup::new(session.attempt_view().gate(), tables).take_attempt();
    T::abort(held).await;
}

/// Closes the gate of a run whose future dropped, and empties its slots.
pub(crate) fn clear_run<T: Tables, C: EventContext>(tables: &T, context: &C) {
    if let Ok(session) = context.state(Registered::new(LifecycleAccess)) {
        drop(AttemptCleanup::new(session.attempt_view().gate(), tables));
    }
}
