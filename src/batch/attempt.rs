//! The leaf's run of one attempt: the handler call, the checkpoints that it
//! asks for, and the two phases at its end.

use super::Flushed;
use super::context::HoldingContext;
use super::error::{AttemptError, PhaseFailure};
use super::gate::{AttemptGate, OpenAttempt, Sharing};
use super::held::{Outbox, Unflushed};
use super::method::phases_ended;
use super::signal::Canceller;
use super::tables::{Tables, phases};
use crate::consumer::DemandType;
use crate::consumer::event_context::EventContext;
use crate::consumer::middleware::end_attempt;
use crate::error::ClassifyError;
use crate::state::descriptor::Registered;
use crate::state::marker::LaterIds;
use crate::state::session::sealed::StateLifecycle;
use crate::state::session::{LifecycleAccess, StageVote};
use std::future::ready;
use std::pin::{Pin, pin};
use std::time::{Duration, Instant};
use tokio::select;

/// The lease of one attempt on its attempt gate and its row. On every exit of
/// the attempt, also a dropped future or a panic, its drop closes the hold
/// gate, empties each used slot, and returns the row.
pub(super) struct AttemptCleanup<'a, T: Tables> {
    gate: &'a AttemptGate,
    tables: &'a T,
    armed: Option<OpenAttempt>,
}

impl<'a, T: Tables> AttemptCleanup<'a, T> {
    /// The lease of an attempt on `gate`, before it closes.
    pub(super) fn new(gate: &'a AttemptGate, tables: &'a T) -> Self {
        Self {
            gate,
            tables,
            armed: None,
        }
    }

    /// Closes the attempt gate, locks the used slots for the phases, and takes
    /// the work that no serve moved out and the [`Sharing`] of the phases.
    pub(super) fn close(&mut self) -> (T::Entries, Option<&'static str>, Unflushed, Sharing) {
        let Some((armed, owed, share)) = self.gate.close() else {
            return Default::default();
        };
        let (held, guard_alive) = self.armed.insert(armed).lock(self.tables);
        (held, guard_alive, owed, share)
    }
}

impl<T: Tables> Drop for AttemptCleanup<'_, T> {
    fn drop(&mut self) {
        if let Some(OpenAttempt {
            row: Some(row),
            used,
            ..
        }) = self
            .armed
            .take()
            .or_else(|| self.gate.close().map(|(armed, ..)| armed))
        {
            self.tables.clear(&row, used);
        }
    }
}

/// Whether an attempt of `demand` may join mergers, per [`Sharing`]. `requested`
/// is whether its message requests a result.
pub(crate) fn may_share(demand: DemandType, requested: bool) -> bool {
    demand == DemandType::Normal && !requested
}

/// Runs one handler call, then ends its attempt with the two phases of
/// [`phases`].
///
/// The handler gets a context that holds its sends and application timer calls
/// until a checkpoint or the end of the attempt. A failed call aborts every
/// object, discards the held work, stages nothing, and returns the handler's
/// error. A failed phase, a failed checkpoint, or a live
/// guard at one aborts each object whose flush did not return `Ok`, and
/// returns the failure with the call's output. The phases get the floor that
/// [`apply`] describes, and their signal never fires before the attempt's
/// cancel. `join` is whether its objects may join mergers.
pub(crate) async fn attempt<T, O, C, Out, E, F, K>(
    tables: &T,
    outbox: &O,
    floor: Duration,
    join: bool,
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
    let holding = HoldingContext::new(context.clone(), outbox.clone());
    let Ok(session) = context.state(Registered::new(LifecycleAccess)) else {
        // An invalidated context has no session, so it holds and stages
        // nothing.
        return call(holding)
            .await
            .map(|output| Flushed::new(output, T::Objects::default()))
            .map_err(AttemptError::Handler);
    };
    let holds = session.attempt_view();
    holds.start_attempt(tables).await;
    let mut lease = AttemptCleanup::new(holds.gate(), tables);
    let (result, failed) = serve(holds.gate(), tables, &context, outbox, pin!(call(holding))).await;

    let error = match (result, failed) {
        (Ok(output), None) => {
            let list = LaterIds::default();
            return finish(lease, output, join, &context, outbox, floor, list).await;
        }
        (Ok(output), Some(failure)) => AttemptError::Phase { output, failure },
        (Err(error), _) => AttemptError::Handler(error),
    };
    let (held, ..) = lease.close();
    T::abort(held).await;
    Err(error)
}

/// Ends an attempt whose calls returned `output`: closes the gate, runs both
/// phases, and stages keyed state with `list`. A guard that is still alive
/// fails the attempt. A failed end aborts each object. The phases metric
/// records the time from the close to the end of phase 2.
pub(super) async fn finish<T, O, C, Out, E>(
    mut lease: AttemptCleanup<'_, T>,
    output: Out,
    join: bool,
    context: &C,
    outbox: &O,
    floor: Duration,
    list: LaterIds,
) -> Result<Flushed<Out, T::Objects>, AttemptError<E, Out, T::Error>>
where
    T: Tables,
    O: Outbox<C::Payload>,
    C: EventContext,
{
    let started = Instant::now();
    let (mut held, guard_alive, owed, share) = lease.close();
    let failure = if let Some(batch) = guard_alive {
        Some(PhaseFailure::GuardAlive { batch })
    } else {
        let share = share.only_if(join);
        let stage = || end_attempt(context, list);
        flush_all::<T, _, _, _, _>(&mut held, owed, share, context, outbox, floor, stage).await
    };
    phases_ended(started, failure.as_ref().map(ClassifyError::classify_error));
    match failure {
        None => Ok(Flushed::new(output, T::objects(held))),
        Some(failure) => {
            T::abort(held).await;
            Err(AttemptError::Phase { output, failure })
        }
    }
}

/// Polls the handler call. Beside it, serves the tickets of checkpoints in
/// order: moves the held work out, runs both phases on it and on the objects
/// used so far, and answers. A serve never holds the call without a poll.
/// When the call returns during a serve, the serve ends first. The first
/// failed serve ends the serves, and returns with the call's output. The
/// leaf serves the checkpoints, because only the leaf knows the batch types.
/// A run serves each of its calls in the same way. The caller pins the call,
/// so the attempt's future holds it once.
pub(super) async fn serve<T, C, O, F>(
    gate: &AttemptGate,
    tables: &T,
    context: &C,
    outbox: &O,
    mut call: Pin<&mut F>,
) -> (F::Output, Option<PhaseFailure<T::Error>>)
where
    T: Tables,
    C: EventContext,
    O: Outbox<C::Payload>,
    F: Future,
{
    loop {
        let ((mut held, guard_alive), owed, ticket) = select! {
            biased;
            output = &mut call => return (output, None),
            asked = gate.asked(tables) => asked,
        };
        // The serve releases the slot locks before it answers, so a
        // checkpoint that returns finds its objects free.
        let mut flush = pin!(async move {
            let failure = if let Some(batch) = guard_alive {
                if let Some(subscription) = tables.subscription() {
                    subscription.busy(batch);
                }
                Some(PhaseFailure::GuardAlive { batch })
            } else {
                // The checkpoint stages keyed state after the serve, so it
                // votes `Ready`.
                // The objects stay in their slots, so the end of the attempt
                // flushes them again.
                let stage = || ready(StageVote::Ready);
                let (share, floor) = (Sharing::default(), Duration::ZERO);
                flush_all::<T, _, _, _, _>(&mut held, owed, share, context, outbox, floor, stage)
                    .await
            };
            drop(held);
            gate.served(ticket, failure.as_ref().map(PhaseFailure::applied));
            failure
        });
        let failure = select! {
            biased;
            failure = &mut flush => failure,
            output = &mut call => return (output, flush.await),
        };
        if failure.is_some() {
            return (call.await, failure);
        }
    }
}

/// Runs both phases on the objects of `held` and on the work of `owed`,
/// beside the stage that `stage` starts. Their clock fires as
/// [`Canceller::watch`] describes, with a floor of `floor`, plus the longest merger
/// wait of `held` when `share` lets its objects join a merger. So the group of
/// another key never fires the signal of a member. A serve passes a zero
/// floor and never joins, so its phases run inside the handler's budget.
async fn flush_all<T, C, O, S, F>(
    held: &mut T::Entries,
    owed: Unflushed,
    share: Sharing,
    context: &C,
    outbox: &O,
    floor: Duration,
    stage: S,
) -> Option<PhaseFailure<T::Error>>
where
    T: Tables,
    C: EventContext,
    O: Outbox<C::Payload>,
    S: FnOnce() -> F,
    F: Future<Output = StageVote>,
{
    let floor = if share.messages().is_some() {
        floor + T::group_wait(held)
    } else {
        floor
    };
    let clock = Canceller::default();
    let signal = clock.signal();
    let flush = pin!(owed.flush(context, outbox, signal));
    let phases = pin!(phases::<T, _, _, _>(held, share, signal, stage, flush));
    clock.watch(context, floor, phases).await
}
