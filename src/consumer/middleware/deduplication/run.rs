//! The dedup filter on the run path, and the fold of the run's calls.
//!
//! The filter reads the head's id and the known ids of the source, in one
//! wave. A seen id splits the run, so each record meets the single-event
//! filter alone. A store read error also splits the run, and each record then
//! meets the single-event filter, which returns the error. A drain that
//! starts before the wave returns abandons the run before the head's call.
//!
//! The fold calls the inner handler once for each record, in offset order,
//! on one session. It pulls each later record from the source only after the
//! call before it settled its event. Between two calls, the session merges
//! the writes of the earlier call into its dirty overlay. After each call,
//! the fold stops the run on these rules, in this order:
//!
//! - A terminal error abandons the run.
//! - A failed call 1, or a call 1 output that does not settle the event, splits
//!   the run.
//! - Such a call k, for k of 2 or more, stops the run before it. The fold asks
//!   the leaf to discard a call that failed, and then ends the attempt of calls
//!   1 to k − 1. When the leaf cannot discard the call, or the call returned an
//!   output, the run runs again, shorter.
//! - Before it pulls the next record, the fold cuts the run on a drain, a batch
//!   object at its limit, or a next call that could exceed half the handler
//!   timeout. The source ends the run when it has no next record.
//! - After the pull, the fold cuts the run before the record on a drain, on a
//!   record whose id the store holds or cannot read, and on a record whose id
//!   repeats an id of the run. The fold reads the store here only for an id
//!   that is not a known id.
//! - The read and the call transition can wait, and a drain can start during
//!   either wait. So the fold checks for a drain again after the transition,
//!   which is the last wait of the fold before a call.
//!
//! A drain never stops a call that the fold handed to the layers below it.
//! That call finishes, also when it first waits for a scheduler permit. The
//! fold itself abandons a run before its head call.
//!
//! The calls that ran before a cut settle, and the rest starts a new attempt.
//! Each call takes the dedup id of its record, and the gate stages the ids of
//! the calls that returned. Then the fold ends the attempt of those calls,
//! once. A failed end splits the run, or abandons it on a terminal error.
//! Each run that stops without an end aborts its batch objects.
//!
//! A call can checkpoint. A whole checkpoint records the ids of the earlier
//! calls, so a later split filters those records at their replay.

use std::future::ready;
use std::iter::once;

use futures::{StreamExt, stream};
use tokio::task::coop::cooperative;
use tracing::Instrument;
use uuid::Uuid;

use super::{DeduplicationError, DeduplicationHandler, DeduplicationStore};
use crate::batch::RunView;
use crate::consumer::event_context::EventContext;
use crate::consumer::message::ConsumerRecord;
use crate::consumer::middleware::run::{
    CallHandler, Cut, Outputs, RunHandler, RunOutcome, RunSource, SplitCause, Stop, abandons,
};
use crate::consumer::middleware::{FallibleHandler, Settlement, next_call};
use crate::error::RetryAlert;
use crate::state::descriptor::Registered;
use crate::state::session::LifecycleAccess;
use crate::state::session::sealed::StateLifecycle;

/// Empties the run's slots if the run's future drops before its end.
struct ClearOnDrop<'a, T: CallHandler, C: EventContext> {
    handler: &'a T,
    context: &'a C,
}

/// How a result stops a run with no end.
enum Halt {
    /// A terminal error abandons the run.
    Abandon,
    /// The run splits.
    Split(SplitCause),
    /// A later call did not settle its event, and the leaf did not discard
    /// it.
    Rerun,
}

/// What the fold does after one call.
enum AfterCall<O, E> {
    /// The call's output settles its event, so the run goes on.
    Next(O),
    /// A terminal error abandons the run.
    Abandon(Result<O, E>),
    /// The call failed. The leaf can discard a later call that failed.
    Errored(E),
    /// The call's output does not settle its event. The leaf closed the
    /// call's work into the attempt, so no discard can drop it.
    Unsettled(O),
}

/// The results of a run's calls, in offset order.
type Calls<T> = Vec<Result<<T as FallibleHandler>::Output, <T as FallibleHandler>::Error>>;

impl<T, S> RunHandler for DeduplicationHandler<T, S>
where
    T: CallHandler,
    S: DeduplicationStore,
{
    async fn on_run<C, R>(&self, context: C, mut run: R) -> RunOutcome<R, Self::Output, Self::Error>
    where
        C: EventContext<Payload = T::Payload>,
        R: RunSource<Payload = T::Payload>,
    {
        let (head, head_id) = run.head();
        let wave = 1 + run.known_ids().count();
        let seen = stream::iter(once(head_id).chain(run.known_ids()))
            .map(|id| cooperative(self.store.exists(id)))
            .buffer_unordered(wave)
            .any(|exists| ready(!matches!(exists, Ok(false))))
            .await;
        if seen {
            return RunOutcome::split(SplitCause::Dedup, run);
        }
        if run.draining() {
            return RunOutcome::Abandoned {
                run,
                results: Vec::new(),
            };
        }
        let Ok(session) = context.state(Registered::new(LifecycleAccess)) else {
            return RunOutcome::split(SplitCause::NoSession, run);
        };
        let gate = session.attempt_view().run_view();
        gate.open_run();
        let _clear = ClearOnDrop {
            handler: &self.inner,
            context: &context,
        };

        let call = |record: ConsumerRecord<T::Payload>, id, demand| {
            let span = record.span();
            let call = self.inner.call(context.clone(), record, id, demand);
            call.instrument(span)
        };
        let first = match step::<T>(call(head, head_id, run.demand(0)).await) {
            AfterCall::Next(output) => output,
            AfterCall::Abandon(result) => {
                return halted(
                    &self.inner,
                    context.clone(),
                    Halt::Abandon,
                    run,
                    vec![result],
                )
                .await;
            }
            AfterCall::Errored(error) => {
                let halt = Halt::Split(SplitCause::CallFailed);
                return halted(&self.inner, context.clone(), halt, run, vec![Err(error)]).await;
            }
            AfterCall::Unsettled(output) => {
                let halt = Halt::Split(SplitCause::Bypassed);
                return halted(&self.inner, context.clone(), halt, run, vec![Ok(output)]).await;
            }
        };
        let mut rest = Vec::new();
        let stop = loop {
            if let Some(cut) = cut_before(&run, gate) {
                break Some(Stop::Cut(cut));
            }
            let Some((record, id)) = run.next().await else {
                break None;
            };
            if let Some(cut) = cut_at(&self.store, &run, id, gate).await {
                break Some(Stop::Cut(cut));
            }
            next_call(&context).await;
            if run.draining() {
                break Some(Stop::Cut(Cut::Draining));
            }
            let index = rest.len() + 1;
            let (halt, result) = match step::<T>(call(record, id, run.demand(index)).await) {
                AfterCall::Next(output) => {
                    if rest.capacity() == 0 {
                        rest.reserve_exact(run.limit().saturating_sub(1));
                    }
                    rest.push(output);
                    continue;
                }
                AfterCall::Abandon(result) => (Halt::Abandon, result),
                AfterCall::Unsettled(output) => (Halt::Rerun, Ok(output)),
                AfterCall::Errored(error) => match self.inner.discard(context.clone()).await {
                    Some(discarded) => break Some(Stop::Failed(error, discarded)),
                    None => (Halt::Rerun, Err(error)),
                },
            };
            let calls = once(Ok(first))
                .chain(rest.into_iter().map(Ok))
                .chain(once(result))
                .collect();
            return halted(&self.inner, context.clone(), halt, run, calls).await;
        };

        ended(&self.inner, context.clone(), run, first, rest, stop).await
    }

    /// No retry layer sits below the filter on the run path.
    fn abort_alert(&self) -> Option<&RetryAlert> {
        None
    }
}

impl<T: CallHandler, C: EventContext> Drop for ClearOnDrop<'_, T, C> {
    fn drop(&mut self) {
        self.handler.clear(self.context);
    }
}

/// Ends the attempt of the calls of `run` that returned `first` and `rest`,
/// once. A failed end splits the run, or abandons it on a terminal error.
async fn ended<T, C, R>(
    inner: &T,
    context: C,
    run: R,
    first: T::Output,
    rest: Vec<T::Output>,
    stop: Option<Stop<T::Error>>,
) -> RunOutcome<R, Option<T::Output>, DeduplicationError<T::Error>>
where
    T: CallHandler,
    C: EventContext<Payload = T::Payload>,
    R: RunSource,
{
    match inner
        .end(context.clone(), &run, rest.len() + 1, first)
        .await
    {
        Ok(first) => {
            let outputs = Outputs { first, rest };
            let ended = RunOutcome::Ended { run, outputs, stop };
            ended.map(Some, DeduplicationError::Inner)
        }
        ended @ Err(_) => {
            let halt = if abandons(&ended) {
                Halt::Abandon
            } else {
                Halt::Split(SplitCause::EndFailed)
            };
            let failed = match stop {
                Some(Stop::Failed(error, _)) => Some(Err(error)),
                Some(Stop::Cut(_)) | None => None,
            };
            let calls = once(ended)
                .chain(rest.into_iter().map(Ok))
                .chain(failed)
                .collect();
            halted(inner, context, halt, run, calls).await
        }
    }
}

/// Aborts the batch objects of a run that `halt` ends before its end, or
/// after a failed end, and returns how the run ended.
async fn halted<T, C, R>(
    inner: &T,
    context: C,
    halt: Halt,
    run: R,
    results: Calls<T>,
) -> RunOutcome<R, Option<T::Output>, DeduplicationError<T::Error>>
where
    T: CallHandler,
    C: EventContext<Payload = T::Payload>,
{
    inner.abort(context).await;
    let ran = match halt {
        Halt::Abandon => RunOutcome::Abandoned { run, results },
        Halt::Split(cause) => RunOutcome::Split {
            run,
            cause,
            results,
        },
        Halt::Rerun => RunOutcome::Rerun { run, results },
    };
    ran.map(Some, DeduplicationError::Inner)
}

/// The cut before the fold pulls the next record of `run`, if any.
fn cut_before<R: RunSource>(run: &R, gate: RunView<'_>) -> Option<Cut> {
    if run.draining() {
        Some(Cut::Draining)
    } else if gate.at_limit() {
        Some(Cut::Limit)
    } else if !gate.admits_call() {
        Some(Cut::Timeout)
    } else {
        None
    }
}

/// The cut before the call of the record of `run` with the dedup id `id`,
/// after the fold pulled it. `store` reads the id only when it is not one of
/// the known ids, which the wave read.
async fn cut_at<S: DeduplicationStore, R: RunSource>(
    store: &S,
    run: &R,
    id: Uuid,
    gate: RunView<'_>,
) -> Option<Cut> {
    let read = || run.known_ids().all(|known| known != id);
    if run.draining() {
        Some(Cut::Draining)
    } else if read() && !matches!(cooperative(store.exists(id)).await, Ok(false)) {
        Some(Cut::DedupCheck)
    } else if gate.holds(id) {
        Some(Cut::Repeated)
    } else {
        None
    }
}

/// The step of the fold after a call returned `result`.
fn step<T: CallHandler>(result: Result<T::Output, T::Error>) -> AfterCall<T::Output, T::Error> {
    match result {
        result if abandons(&result) => AfterCall::Abandon(result),
        Ok(output) if T::settlement(Ok(&output)) == Settlement::Final => AfterCall::Next(output),
        Ok(output) => AfterCall::Unsettled(output),
        Err(error) => AfterCall::Errored(error),
    }
}
