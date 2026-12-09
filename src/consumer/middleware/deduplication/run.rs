//! The dedup filter on the run path, and the fold of the run's calls.
//!
//! The filter reads every id of the run. A seen id splits the run, so each
//! message meets the single-event filter alone. A store read error also
//! splits the run, and each message then meets the single-event filter, which
//! returns the error.
//!
//! The fold calls the inner handler once for each message, in offset order,
//! on one session. Between two calls, the session moves to the next call's
//! epoch and keeps its dirty overlay. After each call, the fold stops the run
//! on these rules, in this order:
//!
//! - A terminal error abandons the run.
//! - A failed call, or an output that does not settle the event, splits the
//!   run.
//! - Before the next call, the fold cuts the run in three cases. These are a
//!   drain, a batch object at its limit, and a next call that could exceed half
//!   the handler timeout. The calls that ran settle, and the rest starts a new
//!   attempt.
//!
//! Then the fold ends the attempt of the calls that ran, once. A failed end
//! splits the run, or abandons it on a terminal error. Each run that stops
//! without an end aborts its batch objects.
//!
//! A call can checkpoint. A whole checkpoint records the ids of the earlier
//! calls, so a later split filters those messages at their replay.

use std::future::ready;
use std::iter::once;

use futures::{StreamExt, stream};
use tokio::task::coop::cooperative;
use tracing::Instrument;

use super::{DeduplicationError, DeduplicationHandler, DeduplicationStore};
use crate::batch::RunView;
use crate::consumer::event_context::EventContext;
use crate::consumer::middleware::run::{
    CallHandler, Cut, RunHandler, RunMessages, RunOutcome, Source, SplitCause, abandons,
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

/// How a result stops a run before its end.
enum Stop {
    /// A terminal error abandons the run.
    Abandon,
    /// The run splits.
    Split(SplitCause),
}

/// The results of a run's calls, in offset order.
type Calls<T> = Vec<Result<<T as FallibleHandler>::Output, <T as FallibleHandler>::Error>>;

impl<T, S> RunHandler for DeduplicationHandler<T, S>
where
    T: CallHandler,
    S: DeduplicationStore,
{
    async fn on_run<C>(
        &self,
        context: C,
        run: RunMessages<T::Payload>,
    ) -> RunOutcome<T::Payload, Self::Output, Self::Error>
    where
        C: EventContext<Payload = T::Payload>,
    {
        let len = run.messages().len();
        let seen = stream::iter(run.ids().iter())
            .map(|id| cooperative(self.store.exists(id)))
            .buffer_unordered(len)
            .any(|exists| ready(!matches!(exists, Ok(false))))
            .await;
        if seen {
            return RunOutcome::split(SplitCause::Dedup, run);
        }
        let Ok(session) = context.state(Registered::new(LifecycleAccess)) else {
            return RunOutcome::split(SplitCause::NoSession, run);
        };
        let gate = session.attempt_view().run_view();
        gate.open_run(run.ids());
        let _clear = ClearOnDrop {
            handler: &self.inner,
            context: &context,
        };

        let mut call_context = context.clone();
        let call = |context: &C, message: &Source<T::Payload>| {
            let call = self.inner.call(context.clone(), message.message().clone());
            call.instrument(message.span())
        };
        let first = match step::<T>(call(&call_context, run.head()).await) {
            AfterCall::Next(output) => output,
            AfterCall::Stop(stop, result) => {
                return stopped(&self.inner, call_context, stop, run, vec![result]).await;
            }
        };
        let mut rest = Vec::with_capacity(len - 1);
        let mut cut = None;
        for index in 1..len {
            cut = cut_before(&run, gate);
            if cut.is_some() {
                break;
            }
            call_context = next_call(call_context).await;
            match step::<T>(call(&call_context, &run.messages()[index]).await) {
                AfterCall::Next(output) => rest.push(output),
                AfterCall::Stop(stop, result) => {
                    let calls = once(Ok(first))
                        .chain(rest.into_iter().map(Ok))
                        .chain(once(result))
                        .collect();
                    return stopped(&self.inner, call_context, stop, run, calls).await;
                }
            }
        }

        let ran = rest.len() + 1;
        match self.inner.end(call_context.clone(), &run, ran, first).await {
            Ok(first) => {
                RunOutcome::map(run.ended(first, rest, cut), Some, DeduplicationError::Inner)
            }
            ended @ Err(_) => {
                let stop = if abandons(&ended) {
                    Stop::Abandon
                } else {
                    Stop::Split(SplitCause::EndFailed)
                };
                let calls = once(ended).chain(rest.into_iter().map(Ok)).collect();
                stopped(&self.inner, call_context, stop, run, calls).await
            }
        }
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

/// Aborts the batch objects of a run that `stop` ends before its end, or
/// after a failed end, and returns how the run ended.
async fn stopped<T, C>(
    inner: &T,
    context: C,
    stop: Stop,
    run: RunMessages<T::Payload>,
    calls: Calls<T>,
) -> RunOutcome<T::Payload, Option<T::Output>, DeduplicationError<T::Error>>
where
    T: CallHandler,
    C: EventContext<Payload = T::Payload>,
{
    inner.abort(context).await;
    let sources = run.into_sources();
    let ran = match stop {
        Stop::Abandon => RunOutcome::Abandoned(sources, calls),
        Stop::Split(cause) => RunOutcome::Split(cause, sources, calls),
    };
    ran.map(Some, DeduplicationError::Inner)
}

/// The cut before the next call of `run`, if any.
fn cut_before<P>(run: &RunMessages<P>, gate: RunView<'_>) -> Option<Cut> {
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

/// What the fold does after one call.
enum AfterCall<O, E> {
    /// The call's output settles its event, so the run goes on.
    Next(O),
    /// The result stops the run.
    Stop(Stop, Result<O, E>),
}

/// The step of the fold after a call returned `result`.
fn step<T: CallHandler>(result: Result<T::Output, T::Error>) -> AfterCall<T::Output, T::Error> {
    match result {
        result if abandons(&result) => AfterCall::Stop(Stop::Abandon, result),
        Ok(output) if T::settlement(Ok(&output)) == Settlement::Final => AfterCall::Next(output),
        Ok(output) => AfterCall::Stop(Stop::Split(SplitCause::Bypassed), Ok(output)),
        Err(error) => AfterCall::Stop(Stop::Split(SplitCause::CallFailed), Err(error)),
    }
}
