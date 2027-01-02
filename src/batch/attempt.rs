//! The leaf handler's run of one attempt: the handler call, the commits that
//! it asks for, and the two phases at its end.

use super::context::HoldingContext;
use super::error::{AttemptError, FlushCause, FlushError, PhaseFailure};
use super::gate::{AttemptGate, JoinFacts, OpenAttempt, ServeView};
use super::held::{Outbox, SEND, Unflushed};
use super::method::phases_ended;
use super::signal::Canceller;
use super::tables::{Stage, Tables, phases};
use super::{CommitKind, Flushed};
use crate::consumer::DemandType;
use crate::consumer::event_context::EventContext;
use crate::consumer::middleware::end_attempt;
use crate::coordinator::{Plan, Transactional};
use crate::error::{ClassifyError, ErrorCategory};
use crate::state::descriptor::Registered;
use crate::state::marker::LaterIds;
use crate::state::session::sealed::{MarkerIdentity, StateLifecycle};
use crate::state::session::{LifecycleAccess, StageStatus};
use std::future::ready;
use std::pin::pin;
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

    /// Takes the open attempt out of the gate, and takes the objects of the
    /// used slots for the phases: the current objects and the retired ones.
    /// Takes the work that no serve moved out, and the [`JoinFacts`] of the
    /// phases. It holds the access locks of the row while it takes the
    /// objects, so it waits for each async access that still runs.
    pub(super) async fn take_attempt(&mut self) -> (T::Entries, T::Objects, Unflushed, JoinFacts) {
        let Some((open, locks, unflushed, facts)) = self.gate.take_attempt() else {
            return Default::default();
        };
        let Some(used) = self.open.insert(open).used() else {
            return (
                T::Entries::default(),
                T::Objects::default(),
                unflushed,
                facts,
            );
        };
        let access = locks.lock().await;
        let held = self.tables.take(used);
        drop(access);
        (held, self.tables.retired(used), unflushed, facts)
    }
}

impl<T: Tables> Drop for AttemptCleanup<'_, T> {
    fn drop(&mut self) {
        let open = (self.open.take()).or_else(|| self.gate.take_attempt().map(|(open, ..)| open));
        if let Some(used) = open.as_ref().and_then(OpenAttempt::used) {
            self.tables.clear(used);
        }
    }
}

/// Whether an attempt of `demand` may join groups, per [`JoinFacts`].
pub(crate) fn may_join(demand: DemandType) -> bool {
    demand == DemandType::Normal
}

/// Runs one handler call, then ends its attempt with the two phases of
/// [`phases`].
///
/// The handler gets a context that holds its sends, application timer calls,
/// and answers until a commit or the end of the attempt. A failed call aborts
/// every object, discards the held work, stages nothing, and returns the
/// handler's error.
///
/// A failed phase or a failed commit aborts each object whose flush did not
/// return `Ok`. The attempt then returns the failure with the call's output.
/// After a failed commit, the attempt still delivers the answers of the
/// calls that returned `Ok`, within the floor. The phases run with the floor
/// that [`flush_all`] describes. `join` is whether its objects may join
/// groups.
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
    let mut cleanup = AttemptCleanup::new(session.attempt_view().gate(), tables);
    let (result, failed) = serve(tables, &context, &session, outbox, call).await;
    let error = match (result, failed) {
        (Ok(output), None) => {
            let list = LaterIds::default();
            return finish(cleanup, output, join, &context, outbox, floor, list).await;
        }
        (Ok(output), Some(failure)) => AttemptError::Phase { output, failure },
        (Err(error), failed) => AttemptError::handler(error, failed.as_ref()),
    };
    if let AttemptError::Phase { .. } = error {
        answer_and_abort(cleanup, &context, outbox, floor).await;
    } else {
        let (held, ..) = cleanup.take_attempt().await;
        T::abort(held).await;
    }
    Err(error)
}

/// A failed commit cannot retract the answer of a successful call.
pub(super) async fn answer_and_abort<T: Tables, C: EventContext>(
    mut cleanup: AttemptCleanup<'_, T>,
    context: &C,
    outbox: &impl Outbox<C::Payload>,
    floor: Duration,
) {
    let (held, _, unflushed, _) = cleanup.take_attempt().await;
    let canceller = Canceller::default();
    let answers = unflushed.answer::<C::Payload, _>(outbox, canceller.signal());
    canceller.watch(context, floor, pin!(answers)).await;
    T::abort(held).await;
}

/// Ends an attempt whose calls returned `output`: takes the attempt out of the
/// gate, runs both phases, and stages keyed state with `list`. A `list` that
/// is not empty makes the attempt a run of two or more calls. A failed end
/// aborts each object that did not flush, and drops the retired ones. The
/// phases metric records the time from the call to `take_attempt` to the end
/// of phase 2.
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
    let (mut held, retired, unflushed, facts) = cleanup.take_attempt().await;
    // The group can form before checkout fixes the members of a transaction.
    // A group across transactions could hold one lease and wait for another.
    let transactional = unflushed.transactional(context);
    // A state-only commit can still remove collections from the decision.
    if transactional && let Ok(session) = context.state(Registered::new(LifecycleAccess)) {
        session.wait_for_checkpoint().await;
    }

    let facts = facts.only_if(join && !transactional);
    // A transaction keeps its records only with its stage, so a rejected
    // stage fails an attempt that sends transactionally.
    let stage = Stage {
        rejects: !list.is_empty() || transactional,
        publish: Some(Plan::Attempt { later: list.len() }),
        start: || end_attempt(context, list),
    };
    let failure =
        flush_all::<T, _, _, _, _>(&mut held, unflushed, facts, context, outbox, floor, stage)
            .await;
    phases_ended(started, failure.as_ref().map(ClassifyError::classify_error));
    match failure {
        None => Ok(Flushed::new(output, T::objects(held, retired))),
        Some(failure) => {
            T::abort(held).await;
            Err(AttemptError::Phase { output, failure })
        }
    }
}

/// Polls the handler call. Beside it, serves the tickets of commits in order.
/// A serve moves the held work and the current objects out, and runs both
/// phases on them. Each flushed object then retires in its slot, and the
/// serve answers the ticket. The next access makes a fresh object. The call
/// keeps running during a serve. When the call returns during a serve, the
/// call ends at once, and then the serve ends. The first failed serve ends
/// the serves, and returns with the call's output. A call that returns after
/// a commit of the attempt failed, or that left the Kafka transaction of a
/// serve to no commit, also fails the attempt.
///
/// The live call ends when this future drops.
pub(super) async fn serve<T, C, O, F>(
    tables: &T,
    context: &C,
    session: &C::State,
    outbox: &O,
    call: impl FnOnce(HoldingContext<C, O>) -> F,
) -> (F::Output, Option<PhaseFailure<T::Error>>)
where
    T: Tables,
    C: EventContext,
    O: Outbox<C::Payload>,
    F: Future,
{
    let gate = session.attempt_view().gate();
    let live = gate.start_call(tables, session.send_source()).await;
    let holding = HoldingContext::new(context.clone(), outbox.clone(), Some(live.scope()));
    let mut call = pin!(call(holding));
    let serves = live.gate.serve_view();
    let mut checkpoint = None;
    let output = loop {
        let (used, unflushed, ticket, access) = select! {
            biased;
            output = &mut call => break output,
            asked = serves.asked() => asked,
        };
        if unflushed.transactional(context) {
            checkpoint = Some(session);
        }
        let mut flush = pin!(async move {
            let mut held = used.map_or_else(T::Entries::default, |used| tables.take(used));
            drop(access);
            // The commit stages keyed state after the serve, so the stage
            // result is `Ready`.
            let stage = Stage {
                start: || ready(StageStatus::Ready),
                rejects: false,
                publish: (ticket.kind == CommitKind::Whole).then_some(Plan::Commit {
                    calls: ticket.calls,
                }),
            };
            let (facts, floor) = (JoinFacts::default(), Duration::ZERO);
            let failure = flush_all::<T, _, _, _, _>(
                &mut held, unflushed, facts, context, outbox, floor, stage,
            )
            .await;
            T::retire(held).await;
            serves.served(ticket, failure.as_ref().map(PhaseFailure::applied));
            failure
        });
        let failure = select! {
            biased;
            failure = &mut flush => failure,
            output = &mut call => {
                drop(live);
                let failure = flush.await;
                return (output, failure.or(left(serves, checkpoint).await));
            }
        };
        if failure.is_some() {
            return (call.await, failure);
        }
    };
    drop(live);
    (output, left(serves, checkpoint).await)
}

/// A call can leave a commit before Kafka reports its outcome. Close the
/// call scope first so no new commit can start. Check the last decision
/// before the next call or the final flush.
async fn left<F>(
    serves: ServeView<'_>,
    checkpoint: Option<&impl StateLifecycle>,
) -> Option<PhaseFailure<F>> {
    let session = checkpoint?;
    // Record a return before the decision while the abort can still wait.
    // A later stage rejection must not turn this retry into a permanent error.
    let early = session.publishing().then_some(ErrorCategory::Transient);
    let failure = serves.left(early, None);
    session.wait_for_checkpoint().await;
    let error = if session.recovery_owns() {
        serves.left(
            Some(ErrorCategory::Terminal),
            session.transactional().released(),
        )
    } else {
        failure
    }?;
    Some(PhaseFailure::HeldWork {
        batch: SEND,
        category: error.classify_error(),
        cause: match error {
            FlushError::Batch { cause, .. } => cause,
            FlushError::Reentered => FlushCause::Unpublished,
        },
    })
}

/// Runs both phases on the objects of `held` and on the unflushed work of
/// `unflushed`, beside the stage that `stage` starts. The phases end by the
/// rule of [`Canceller::watch`]. Its floor is `floor`. When `facts` let the
/// objects join a group, the floor also includes the longest group wait of
/// `held`. The group of another key then never cancels the signal of a member.
/// A serve passes a zero floor and never joins, so its phases run inside the
/// handler timeout.
async fn flush_all<T, C, O, S, F>(
    held: &mut T::Entries,
    unflushed: Unflushed,
    facts: JoinFacts,
    context: &C,
    outbox: &O,
    floor: Duration,
    stage: Stage<S>,
) -> Option<PhaseFailure<T::Error>>
where
    T: Tables,
    C: EventContext,
    O: Outbox<C::Payload>,
    S: FnOnce() -> F,
    F: Future<Output = StageStatus>,
{
    let floor = if facts.messages().is_some() {
        floor + T::group_wait(held)
    } else {
        floor
    };
    let canceller = Canceller::default();
    let cancel = canceller.signal();
    // The held flush is most of the size of an attempt's future. Every
    // middleware layer above holds that future, so the heap keeps the flush.
    let flush = Box::pin(unflushed.flush(context, outbox, cancel, stage.publish));
    let phases = pin!(phases::<T, _, _, _>(held, facts, cancel, stage, flush));
    canceller.watch(context, floor, phases).await
}
