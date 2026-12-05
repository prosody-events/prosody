//! The leaf's run of one attempt: the handler call, the mid-handler commits
//! that it asks for, and the two phases at its end.

use super::Flushed;
use super::error::{ApplyError, AttemptError, PhaseFailure};
use super::hold::{Armed, HoldGate};
use super::signal::Clock;
use super::tables::{Ready, Tables};
use crate::consumer::event_context::EventContext;
use crate::consumer::middleware::end_attempt;
use crate::error::ClassifyError;
use crate::state::descriptor::Registered;
use crate::state::session::LifecycleAccess;
use crate::state::session::sealed::{StageVote, StateLifecycle};
use futures::future::join;
use std::pin::pin;
use std::time::Duration;
use tokio::select;

/// The lease of one attempt on its row. On every exit of the attempt, also a
/// dropped future or a panic, its drop closes the hold gate, empties each used
/// slot, and returns the row.
struct Lease<'a, T: Tables> {
    gate: &'a HoldGate,
    tables: &'a T,
    armed: Option<Armed>,
}

/// Runs one handler call, then ends its attempt.
///
/// A failed call aborts every object, stages nothing, and returns the
/// handler's error. After a successful call, phase 1 stages keyed state
/// concurrently with each prepare and each flush of an object without a
/// prepare. Phase 2 flushes the prepared objects, and only the value that a
/// fully successful phase 1 produces starts it. A failure of either phase
/// aborts each object whose flush did not return `Ok`, and returns the most
/// severe failure with the call's output.
///
/// A rejected stage fails the attempt only when an object prepares. Otherwise
/// settle restores the stage and commits the source without its changes. A
/// stage that shutdown stopped fails the attempt `Terminal`.
pub(crate) async fn run<T, C, O, E, F, K>(
    tables: &T,
    context: C,
    call: K,
) -> Result<Flushed<O, T::Objects>, AttemptError<E, O, T::Error>>
where
    T: Tables,
    C: EventContext,
    F: Future<Output = Result<O, E>>,
    K: FnOnce(C) -> F,
{
    let Ok(session) = context.state(Registered::new(LifecycleAccess)) else {
        // An invalidated context has no session, so it holds and stages
        // nothing.
        return call(context)
            .await
            .map(|output| Flushed::new(output, T::Objects::default()))
            .map_err(AttemptError::Handler);
    };
    let holds = session.holds();
    let subscription = tables.subscription();

    let mut lease = None;
    let result = match subscription {
        Some(subscription) => {
            holds.arm(subscription.claim().await);
            let lease = lease.insert(Lease {
                gate: holds.gate(),
                tables,
                armed: None,
            });
            serve(lease, &context, subscription.floor(), call(context.clone())).await
        }
        None => call(context.clone()).await,
    };
    let (mut held, lent) = lease.as_mut().map_or_else(Default::default, Lease::close);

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
    let signal = clock.signal();
    let floor = subscription.map_or(Duration::ZERO, |subscription| subscription.floor());
    let stage = clock
        .watch(&context, floor, async {
            let (vote, ()) = join(end_attempt(&context), T::phase_one(&mut held, signal)).await;
            let tally = T::tally(&held);
            let stage = stage_failure(vote, tally.prepared());
            if let Some(ready) = Ready::join(stage.is_none(), tally) {
                T::phase_two(&mut held, &ready, signal).await;
            }
            stage
        })
        .await;

    let batch = T::worst(&mut held).map(PhaseFailure::Batch);
    let failure = match (stage, batch) {
        (Some(stage), Some(batch))
            if batch.classify_error().severity() > stage.classify_error().severity() =>
        {
            Some(batch)
        }
        (Some(stage), _) => Some(stage),
        (None, batch) => batch,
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
/// both phases on the objects used so far, and answers. A serve never holds
/// the call without a poll. When the call returns during a serve, the serve
/// ends first.
async fn serve<T, C, F>(lease: &Lease<'_, T>, context: &C, floor: Duration, call: F) -> F::Output
where
    T: Tables,
    C: EventContext,
    F: Future,
{
    let Lease { gate, tables, .. } = *lease;
    let mut call = pin!(call);
    loop {
        let (ticket, (held, lent)) = select! {
            biased;
            output = &mut call => return output,
            request = gate.asked(|row, used| tables.lock(row, used)) => request,
        };
        let mut commit = pin!(async {
            let answer = match lent {
                Some(batch) => Err(ApplyError::Busy { batch }),
                None => apply::<T, C>(held, context, floor).await,
            };
            gate.answer(ticket, answer);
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

/// Runs both phases on the objects of a mid-handler commit. The objects stay
/// in their slots, so the end of the attempt flushes them again.
async fn apply<T: Tables, C: EventContext>(
    mut held: T::Held,
    context: &C,
    floor: Duration,
) -> Result<(), ApplyError> {
    let clock = Clock::default();
    let signal = clock.signal();
    clock
        .watch(context, floor, async {
            T::phase_one(&mut held, signal).await;
            if let Some(ready) = Ready::join(true, T::tally(&held)) {
                T::phase_two(&mut held, &ready, signal).await;
            }
        })
        .await;
    T::worst(&mut held).map_or(Ok(()), |failure| {
        Err(ApplyError::Batch {
            batch: failure.batch,
            category: failure.category,
        })
    })
}

/// The failure that a stage vote adds to the phases. A rejected stage is a
/// failure only when an object of the attempt prepares.
fn stage_failure<F>(vote: StageVote, prepared: bool) -> Option<PhaseFailure<F>> {
    match vote {
        StageVote::Ready => None,
        StageVote::Rejected => prepared.then_some(PhaseFailure::StageRejected),
        StageVote::Abandoned => Some(PhaseFailure::StageAbandoned),
    }
}

impl<T: Tables> Lease<'_, T> {
    /// Closes the hold gate and locks the used slots for the phases.
    fn close(&mut self) -> (T::Held, Option<&'static str>) {
        self.armed = self.gate.close();
        self.armed.as_ref().map_or_else(Default::default, |armed| {
            self.tables.lock(armed.row(), armed.used())
        })
    }
}

impl<T: Tables> Drop for Lease<'_, T> {
    fn drop(&mut self) {
        if let Some(armed) = self.armed.take().or_else(|| self.gate.close()) {
            self.tables.clear(armed.row(), armed.used());
        }
    }
}
