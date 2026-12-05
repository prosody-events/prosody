//! The leaf's part in a run: each call, the end, and the cleanup of a run
//! that does not end. The end finds the gate that the calls kept open, and it
//! applies their work once.

use super::Flushed;
use super::attempt::{Lease, finish};
use super::context::Holding;
use super::effects::Outbox;
use super::error::{AttemptError, PhaseFailure};
use super::table::Subscription;
use super::tables::Tables;
use crate::consumer::event_context::EventContext;
use crate::state::descriptor::Registered;
use crate::state::marker::RunList;
use crate::state::session::LifecycleAccess;
use crate::state::session::sealed::StateLifecycle;
use futures::future::OptionFuture;
use std::time::Duration;

/// One call of a run. The first call arms the hold gate, and every call
/// leaves it open, so the call's batch work, sends, and timer changes wait
/// for the end of the run. A failed call leaves its objects for the run's
/// abort. After a call, an object that asks to flush cuts the run. A guard
/// that is still alive when the call returns fails the call.
pub(crate) async fn call<T, O, C, Out, E, F, K>(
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
    K: FnOnce(Holding<C, O>) -> F,
{
    let holding = Holding::new(context.clone(), outbox.clone());
    let Ok(session) = context.state(Registered::new(LifecycleAccess)) else {
        return call(holding)
            .await
            .map(|output| Flushed::new(output, T::Objects::default()))
            .map_err(AttemptError::Handler);
    };
    let holds = session.holds();
    if !holds.is_open() {
        let claim = OptionFuture::from(tables.subscription().map(Subscription::claim));
        holds.arm(claim.await);
    }
    let output = call(holding).await.map_err(AttemptError::Handler)?;

    // The slots lock under the gate mutex, and the objects answer outside it.
    let gate = holds.run_gate();
    let (held, lent) = gate.lock_used(|row, used| tables.lock(row, used));
    if let Some(batch) = lent {
        let failure = PhaseFailure::Lent { batch };
        return Err(AttemptError::Phase { output, failure });
    }
    if T::should_flush(&held) {
        gate.ask_flush();
    }
    Ok(Flushed::new(output, T::Objects::default()))
}

/// Ends a run whose first call returned `output`: applies the held work of
/// every call once, and stages keyed state with `list`. The end never arms
/// the gate.
pub(crate) async fn end<T, O, C, Out, E>(
    tables: &T,
    outbox: &O,
    floor: Duration,
    context: C,
    list: RunList,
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
    let lease = Lease::new(session.holds().gate(), tables);
    finish(lease, output, false, &context, outbox, floor, list).await
}

/// Aborts each object of a run that splits before its end, and empties its
/// slots.
pub(crate) async fn abort<T: Tables, C: EventContext>(tables: &T, context: &C) {
    let Ok(session) = context.state(Registered::new(LifecycleAccess)) else {
        return;
    };
    let gate = session.holds().gate();
    let (held, _lent, _owed) = Lease::new(gate, tables).close();
    T::abort(held, gate).await;
}

/// Closes the gate of a run whose future dropped, and empties its slots.
pub(crate) fn clear<T: Tables, C: EventContext>(tables: &T, context: &C) {
    if let Ok(session) = context.state(Registered::new(LifecycleAccess)) {
        drop(Lease::new(session.holds().gate(), tables));
    }
}
