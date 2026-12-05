//! The leaf's run of one attempt: the handler call, the mid-handler commits
//! that it asks for, and the two phases at its end.

use super::Flushed;
use super::context::Holding;
use super::effects::{Outbox, Owed};
use super::error::{AttemptError, PhaseFailure};
use super::hold::{Armed, HoldGate, Share};
use super::signal::Clock;
use super::table::Subscription;
use super::tables::{Tables, phases};
use crate::consumer::DemandType;
use crate::consumer::event_context::EventContext;
use crate::consumer::middleware::end_attempt;
use crate::state::descriptor::Registered;
use crate::state::marker::RunList;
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
pub(super) struct Lease<'a, T: Tables> {
    gate: &'a HoldGate,
    tables: &'a T,
    armed: Option<Armed>,
}

impl<'a, T: Tables> Lease<'a, T> {
    /// The lease of an attempt on `gate`, before it closes.
    pub(super) fn new(gate: &'a HoldGate, tables: &'a T) -> Self {
        Self {
            gate,
            tables,
            armed: None,
        }
    }

    /// Closes the hold gate, locks the used slots for the phases, and takes
    /// the work that no serve moved out.
    pub(super) fn close(&mut self) -> (T::Held, Option<&'static str>, Owed) {
        let Some((armed, owed)) = self.gate.close() else {
            return Default::default();
        };
        let armed = self.armed.insert(armed);
        let (held, lent) = armed
            .row
            .as_ref()
            .map_or_else(Default::default, |row| self.tables.lock(row, armed.used));
        (held, lent, owed)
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

/// Whether an attempt of `demand` may join lanes, per [`Share`].
pub(crate) fn shares(demand: DemandType, response: bool) -> bool {
    demand == DemandType::Normal && !response
}

/// Runs one handler call, then ends its attempt.
///
/// The handler gets a context that holds its sends and application timer calls
/// until a mid-handler commit or the end of the attempt. A failed call aborts
/// every object, discards the held work, stages nothing, and returns the
/// handler's error. After a successful call, phase 1 stages keyed state
/// concurrently with each prepare, each flush of an object without a prepare,
/// and the flush of the held work. Phase 2 flushes the prepared objects, and
/// only the value that a fully successful phase 1 produces starts it. A failure
/// of either phase aborts each object whose flush did not return `Ok`, and
/// returns the most severe failure with the call's output. A failed
/// mid-handler commit, or a live guard at one, fails the attempt the same
/// way, with the failure that `serve` returns.
///
/// A rejected stage fails the attempt only when an object prepares. A stage
/// that shutdown stopped fails the attempt `Terminal`. The phases get at least
/// `floor` of time outside lane waits, and their signal never fires before
/// the attempt's cancel. `join` is whether its objects may join lanes.
pub(crate) async fn run<T, O, C, Out, E, F, K>(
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
    let mut lease = Lease::new(holds.gate(), tables);
    let (result, failed) = serve(&lease, &context, outbox, pin!(call(holding))).await;

    let error = match (result, failed) {
        (Ok(output), None) => {
            return finish(
                lease,
                output,
                join,
                &context,
                outbox,
                floor,
                RunList::default(),
            )
            .await;
        }
        (Ok(output), Some(failure)) => AttemptError::Phase { output, failure },
        (Err(error), _) => AttemptError::Handler(error),
    };
    let (held, _lent, _owed) = lease.close();
    T::abort(held, lease.gate).await;
    Err(error)
}

/// Ends an attempt whose calls returned `output`: closes the gate, runs both
/// phases, and stages keyed state with `list`. A guard that is still alive
/// fails the attempt. A failed end aborts each object.
pub(super) async fn finish<T, O, C, Out, E>(
    mut lease: Lease<'_, T>,
    output: Out,
    join: bool,
    context: &C,
    outbox: &O,
    floor: Duration,
    list: RunList,
) -> Result<Flushed<Out, T::Objects>, AttemptError<E, Out, T::Error>>
where
    T: Tables,
    O: Outbox<C::Payload>,
    C: EventContext,
{
    let (mut held, lent, owed) = lease.close();
    let failure = if let Some(batch) = lent {
        Some(PhaseFailure::Lent { batch })
    } else {
        let share = lease.gate.share(join);
        let stage = || end_attempt(context, list);
        apply::<T, _, _, _, _>(&mut held, owed, share, context, outbox, floor, stage).await
    };
    match failure {
        None => Ok(Flushed::new(output, T::objects(held))),
        Some(failure) => {
            T::abort(held, lease.gate).await;
            Err(AttemptError::Phase { output, failure })
        }
    }
}

/// Polls the handler call. Beside it, serves the tickets of mid-handler
/// commits in order: moves the held work out, runs both phases on it and on
/// the objects used so far, and answers. A serve never holds the call
/// without a poll. When the call returns during a serve, the serve ends
/// first. The first failed serve ends the serves, and returns with the
/// call's output. The leaf serves the commits, because only the leaf knows
/// the batch types. The caller pins the call, so the attempt's future holds
/// it once.
async fn serve<T, C, O, F>(
    lease: &Lease<'_, T>,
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
    let Lease { gate, tables, .. } = *lease;
    loop {
        let ((mut held, lent), owed, ticket) = select! {
            biased;
            output = &mut call => return (output, None),
            asked = gate.asked(|row, used| tables.lock(row, used)) => asked,
        };
        // The serve releases the slot locks before it answers, so a commit
        // that returns finds its objects free.
        let mut flush = pin!(async move {
            let failure = if let Some(batch) = lent {
                if let Some(subscription) = tables.subscription() {
                    subscription.busy(batch);
                }
                Some(PhaseFailure::Lent { batch })
            } else {
                // Keyed state has no stage at a commit, so it votes `Ready`.
                // The objects stay in their slots, so the end of the attempt
                // flushes them again.
                let stage = || ready(StageVote::Ready);
                let share = gate.share(false);
                let floor = Duration::ZERO;
                apply::<T, _, _, _, _>(&mut held, owed, share, context, outbox, floor, stage).await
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
/// [`Clock::watch`] describes. A serve passes a zero floor, so its phases run
/// inside the handler's budget.
async fn apply<T, C, O, S, F>(
    held: &mut T::Held,
    owed: Owed,
    share: Share<'_>,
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
    let clock = Clock::default();
    let signal = clock.signal();
    let flush = pin!(owed.flush(context, outbox, signal));
    let phases = pin!(phases::<T, _, _, _>(held, share, signal, stage, flush));
    clock.watch(context, floor, phases).await
}
