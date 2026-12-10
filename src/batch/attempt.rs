//! The leaf handler's run of one attempt: the handler call, the commits that
//! it asks for, and the two phases at its end.

use super::Flushed;
use super::context::HoldingContext;
use super::error::{AttemptError, PhaseFailure};
use super::gate::{AttemptGate, LiveCall, OpenAttempt, Sharing};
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
use crate::state::session::{LifecycleAccess, StageStatus};
use std::future::ready;
use std::pin::{Pin, pin};
use std::time::{Duration, Instant};
use tokio::select;

/// The cleanup of one attempt on its attempt gate and its row. Its drop takes
/// the open attempt out of the gate, empties each used slot, and returns the
/// row. The drop runs on every exit, including a dropped future or a panic.
pub(super) struct AttemptCleanup<'a, T: Tables> {
    gate: &'a AttemptGate,
    tables: &'a T,
    open: Option<OpenAttempt>,
}

impl<'a, T: Tables> AttemptCleanup<'a, T> {
    /// The cleanup of an attempt on `gate`, before it takes the attempt.
    pub(super) fn new(gate: &'a AttemptGate, tables: &'a T) -> Self {
        Self {
            gate,
            tables,
            open: None,
        }
    }

    /// Takes the open attempt out of the gate and locks the used slots for
    /// the phases. Takes the work that no serve moved out, and the
    /// [`Sharing`] of the phases.
    pub(super) fn take_attempt(
        &mut self,
    ) -> (T::Entries, Option<&'static str>, Unflushed, Sharing) {
        let Some((open, unflushed, share)) = self.gate.take_attempt() else {
            return Default::default();
        };
        let (held, guard_alive) = self.open.insert(open).lock(self.tables);
        (held, guard_alive, unflushed, share)
    }
}

impl<T: Tables> Drop for AttemptCleanup<'_, T> {
    fn drop(&mut self) {
        if let Some(OpenAttempt {
            row: Some(row),
            used,
            ..
        }) = self
            .open
            .take()
            .or_else(|| self.gate.take_attempt().map(|(open, ..)| open))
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
/// until a commit or the end of the attempt. A failed call aborts every
/// object, discards the held work, stages nothing, and returns the handler's
/// error.
///
/// A failed phase or a failed commit aborts each object whose flush did not
/// return `Ok`. A live guard at a commit or at the end does the same. The
/// attempt then returns the failure with the call's output. The phases run
/// with the floor that [`flush_all`] describes. `join` is whether its objects
/// may join mergers.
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
    let Ok(session) = context.state(Registered::new(LifecycleAccess)) else {
        // An invalidated context has no session, so it holds and stages
        // nothing.
        return call(HoldingContext::new(context.clone(), outbox.clone(), None))
            .await
            .map(|output| Flushed::new(output, T::Objects::default()))
            .map_err(AttemptError::Handler);
    };
    let view = session.attempt_view();
    let live = view.gate().start_call(tables).await;
    let mut cleanup = AttemptCleanup::new(view.gate(), tables);
    let holding = HoldingContext::new(context.clone(), outbox.clone(), Some(live.scope()));
    let (result, failed) = serve(live, tables, &context, outbox, pin!(call(holding))).await;

    let error = match (result, failed) {
        (Ok(output), None) => {
            let list = LaterIds::default();
            return finish(cleanup, output, join, &context, outbox, floor, list).await;
        }
        (Ok(output), Some(failure)) => AttemptError::Phase { output, failure },
        (Err(error), _) => AttemptError::Handler(error),
    };
    let (held, ..) = cleanup.take_attempt();
    T::abort(held).await;
    Err(error)
}

/// Ends an attempt whose calls returned `output`: takes the attempt out of the
/// gate, runs both phases, and stages keyed state with `list`. A live guard
/// fails the attempt. A failed end aborts each object. The phases metric
/// records the time from the call to `take_attempt` to the end of phase 2.
pub(super) async fn finish<T, O, C, Out, E>(
    mut cleanup: AttemptCleanup<'_, T>,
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
    let (mut held, guard_alive, unflushed, share) = cleanup.take_attempt();
    let failure = if let Some(batch) = guard_alive {
        Some(PhaseFailure::GuardAlive { batch })
    } else {
        let share = share.only_if(join);
        let stage = || end_attempt(context, list);
        flush_all::<T, _, _, _, _>(&mut held, unflushed, share, context, outbox, floor, stage).await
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

/// Polls the handler call. Beside it, serves the tickets of commits in order.
/// A serve moves the held work out, runs both phases on it and on the objects
/// used so far, and answers the ticket. The call keeps running during a
/// serve. When the call returns during a serve, the call ends at once, and
/// then the serve ends. The first failed serve ends the serves, and returns
/// with the call's output.
///
/// The leaf handler serves the commits, because only the leaf handler knows
/// the batch types. The caller pins the call, so the attempt's future holds it
/// once. `serve` owns the [`LiveCall`], so the call also ends when `serve`
/// drops.
pub(super) async fn serve<T, C, O, F>(
    live: LiveCall<'_>,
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
    let gate = live.gate;
    loop {
        let ((mut held, guard_alive), unflushed, ticket) = select! {
            biased;
            output = &mut call => return (output, None),
            asked = gate.asked(tables) => asked,
        };
        // The serve releases the slot locks before it answers, so a commit
        // that returns finds its objects free.
        let mut flush = pin!(async move {
            let failure = if let Some(batch) = guard_alive {
                if let Some(subscription) = tables.subscription() {
                    subscription.busy(batch);
                }
                Some(PhaseFailure::GuardAlive { batch })
            } else {
                // The commit stages keyed state after the serve, so the stage
                // result is `Ready`.
                // The objects stay in their slots, so the end of the attempt
                // flushes them again.
                let stage = || ready(StageStatus::Ready);
                let (share, floor) = (Sharing::default(), Duration::ZERO);
                flush_all::<T, _, _, _, _>(
                    &mut held, unflushed, share, context, outbox, floor, stage,
                )
                .await
            };
            drop(held);
            gate.served(ticket, failure.as_ref().map(PhaseFailure::applied));
            failure
        });
        let failure = select! {
            biased;
            failure = &mut flush => failure,
            output = &mut call => {
                drop(live);
                return (output, flush.await);
            }
        };
        if failure.is_some() {
            return (call.await, failure);
        }
    }
}

/// Runs both phases on the objects of `held` and on the unflushed work of
/// `unflushed`, beside the stage that `stage` starts. The phases end by the rule of
/// [`Canceller::watch`]. Its floor is `floor`. When `share` lets the objects
/// join a merger, the floor also includes the longest merger wait of `held`.
/// The group of another key then never cancels the signal of a member. A serve
/// passes a zero floor and never joins, so its phases run inside the handler
/// timeout.
async fn flush_all<T, C, O, S, F>(
    held: &mut T::Entries,
    unflushed: Unflushed,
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
    F: Future<Output = StageStatus>,
{
    let floor = if share.messages().is_some() {
        floor + T::group_wait(held)
    } else {
        floor
    };
    let canceller = Canceller::default();
    let signal = canceller.signal();
    // The held flush is most of the size of an attempt's future. Every
    // middleware layer above holds that future, so the heap keeps the flush.
    let mut flush = Box::pin(unflushed.flush(context, outbox, signal));
    let phases = pin!(phases::<T, _, _, _>(
        held,
        share,
        signal,
        stage,
        flush.as_mut()
    ));
    canceller.watch(context, floor, phases).await
}
