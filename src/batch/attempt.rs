//! The leaf's run of one attempt: the handler call, the mid-handler commits
//! that it asks for, and the two phases at its end.

use super::Flushed;
use super::context::Holding;
use super::effects::{Effects, Outbox, Sends};
use super::error::{ApplyError, AttemptError, PhaseFailure};
use super::hold::{Armed, HoldGate};
use super::signal::Clock;
use super::table::Subscription;
use super::tables::{Tables, phases};
use crate::consumer::event_context::EventContext;
use crate::consumer::middleware::end_attempt;
use crate::state::descriptor::Registered;
use crate::state::session::sealed::StateLifecycle;
use crate::state::session::{LifecycleAccess, StageVote};
use futures::future::OptionFuture;
use std::future::ready;
use std::pin::{Pin, pin};
use std::time::Duration;
use tokio::select;

/// The lease of one attempt on its hold gate and its row. On every exit of
/// the attempt, also a dropped future or a panic, its drop closes the hold
/// gate, empties each used slot, and returns the row.
struct Lease<'a, T: Tables> {
    gate: &'a HoldGate,
    tables: &'a T,
    armed: Option<Armed>,
}

impl<T: Tables> Lease<'_, T> {
    /// Closes the hold gate, locks the used slots for the phases, and takes
    /// the held work.
    fn close(&mut self) -> (T::Held, Option<&'static str>, Effects) {
        let Some((armed, effects)) = self.gate.close() else {
            return Default::default();
        };
        let armed = self.armed.insert(armed);
        let (held, lent) = armed
            .row
            .as_ref()
            .map_or_else(Default::default, |row| self.tables.lock(row, armed.used));
        (held, lent, effects)
    }
}

impl<T: Tables> Drop for Lease<'_, T> {
    fn drop(&mut self) {
        if let Some(Armed {
            row: Some(row),
            used,
            ..
        }) = self
            .armed
            .take()
            .or_else(|| self.gate.close().map(|(armed, _)| armed))
        {
            self.tables.clear(&row, used);
        }
    }
}

/// Runs one handler call, then ends its attempt.
///
/// The handler gets a context that holds its sends and application timer
/// calls until the end of the attempt. A failed call aborts every object,
/// discards the held work, stages nothing, and returns the handler's error.
/// After a successful call, phase 1 stages keyed state concurrently with each
/// prepare, each flush of an object without a prepare, and the flush of the
/// held work. Phase 2 flushes the prepared objects, and only the value that a
/// fully successful phase 1 produces starts it. A failure of either phase
/// aborts each object whose flush did not return `Ok`, and returns the most
/// severe failure with the call's output.
///
/// A rejected stage fails the attempt only when an object prepares. A stage
/// that shutdown stopped fails the attempt `Terminal`. The phases get at least
/// `floor` after the attempt's cancel before their signal fires.
pub(crate) async fn run<T, O, C, Out, E, F, K>(
    tables: &T,
    outbox: &O,
    floor: Duration,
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
        // An invalidated context has no session, so it holds and stages
        // nothing.
        return call(holding)
            .await
            .map(|output| Flushed::new(output, T::Objects::default()))
            .map_err(AttemptError::Handler);
    };
    let holds = session.holds();
    let claim = OptionFuture::from(tables.subscription().map(Subscription::claim));
    holds.arm(claim.await);
    let mut lease = Lease {
        gate: holds.gate(),
        tables,
        armed: None,
    };
    let result = serve(&lease, &context, outbox, pin!(call(holding))).await;
    let (mut held, lent, mut effects) = lease.close();

    let output = match result {
        Ok(output) => output,
        Err(error) => {
            T::abort(held).await;
            return Err(AttemptError::Handler(error));
        }
    };
    if let Some(batch) = lent {
        T::abort(held).await;
        return Err(AttemptError::Phase {
            output,
            failure: PhaseFailure::Lent { batch },
        });
    }

    let clock = Clock::default();
    let failure = {
        let signal = clock.signal();
        let flush = pin!(effects.flush(&context, outbox, signal));
        let phases = pin!(phases::<T, _, _, _>(
            &mut held,
            signal,
            || end_attempt(&context),
            flush,
        ));
        clock.watch(&context, floor, phases).await
    };
    match failure {
        None => Ok(Flushed::new(output, T::objects(held))),
        Some(failure) => {
            T::abort(held).await;
            Err(AttemptError::Phase { output, failure })
        }
    }
}

/// Polls the handler call. Beside it, serves each mid-handler commit: runs
/// both phases on the objects used so far and on the held work, and answers.
/// A serve never holds the call without a poll. When the call returns during
/// a serve, the serve ends first. The caller pins the call, so the attempt's
/// future holds it once.
async fn serve<T, C, O, F>(
    lease: &Lease<'_, T>,
    context: &C,
    outbox: &O,
    mut call: Pin<&mut F>,
) -> F::Output
where
    T: Tables,
    C: EventContext,
    O: Outbox<C::Payload>,
    F: Future,
{
    let Lease { gate, tables, .. } = *lease;
    loop {
        let ((held, lent), effects) = select! {
            biased;
            output = &mut call => return output,
            asked = gate.asked(|row, used| tables.lock(row, used)) => asked,
        };
        let mut commit = pin!(async {
            let (answer, unsent) = match lent {
                Some(batch) => {
                    if let Some(subscription) = tables.subscription() {
                        subscription.busy(batch);
                    }
                    (Err(ApplyError::Busy { batch }), effects.sends)
                }
                None => apply::<T, C, O>(held, effects, context, outbox).await,
            };
            gate.answer(answer, unsent);
        });
        select! {
            biased;
            () = &mut commit => {}
            output = &mut call => {
                commit.await;
                return output;
            }
        }
    }
}

/// Runs both phases on the objects and the held work of a mid-handler
/// commit. Keyed state has no stage there, so it votes `Ready`. The objects
/// stay in their slots, so the end of the attempt flushes them again. The
/// phases of a commit run inside the handler's budget, so their signal fires
/// at the attempt's cancel. Returns the records that the commit did not send.
async fn apply<T, C, O>(
    mut held: T::Held,
    mut effects: Effects,
    context: &C,
    outbox: &O,
) -> (Result<(), ApplyError>, Sends)
where
    T: Tables,
    C: EventContext,
    O: Outbox<C::Payload>,
{
    let clock = Clock::default();
    let failure = {
        let signal = clock.signal();
        let flush = pin!(effects.flush(context, outbox, signal));
        let phases = pin!(phases::<T, _, _, _>(
            &mut held,
            signal,
            || ready(StageVote::Ready),
            flush,
        ));
        clock.watch(context, Duration::ZERO, phases).await
    };
    (
        failure.map_or(Ok(()), |failure| Err(failure.applied())),
        effects.sends,
    )
}
