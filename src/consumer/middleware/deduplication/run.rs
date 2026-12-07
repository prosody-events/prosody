//! The dedup filter on the run path, and the fold of the run's calls.
//!
//! The filter reads every id of the run. A seen id splits the run, so each
//! message meets the single-event filter alone. A store read error also
//! splits the run, and each message then meets the single filter, which
//! returns the error. The fold then calls the
//! inner handler once for each message, in offset order, on one session.
//! Between two calls, the session moves to the next call's epoch and keeps
//! its dirty overlay. After each call, the fold stops the run on these
//! rules, in this order:
//!
//! - A terminal error abandons the run.
//! - A refused mid-handler `commit()` or `rollback()` splits the run.
//! - A failed call, or an output that does not settle the event, splits the
//!   run.
//! - Before the next call, a drain, a batch object that asked to flush, or a
//!   call that could exceed half the handler timeout cuts the run. The calls
//!   that ran settle, and the rest starts a new attempt.
//!
//! Then the fold ends the attempt of the calls that ran, once. A failed end
//! splits the run, or abandons it on a terminal error. Each run that stops
//! without an end aborts its batch objects.

use std::future::ready;
use std::iter::once;

use futures::{StreamExt, stream};
use tokio::task::coop::cooperative;
use tracing::Instrument;

use super::{DeduplicationError, DeduplicationHandler, DeduplicationStore};
use crate::batch::RunGate;
use crate::consumer::event_context::EventContext;
use crate::consumer::message::ConsumerMessage;
use crate::consumer::middleware::run::{
    Cut, Ran, RunCall, RunHandler, RunMessages, SplitCause, abandons,
};
use crate::consumer::middleware::{FallibleHandler, Settlement, next_call};
use crate::error::RetryAlert;
use crate::state::descriptor::Registered;
use crate::state::session::LifecycleAccess;
use crate::state::session::sealed::StateLifecycle;

/// The outputs of a run's calls after the first, in offset order. Only the
/// fold makes it, with at most one output for each message after the head,
/// so each output has its own source.
pub(crate) struct Outputs<O>(Vec<O>);

/// Empties the run's slots if the run's future drops before its end.
struct Clear<'a, T: RunCall, C: EventContext> {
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
    T: RunCall,
    S: DeduplicationStore,
{
    async fn on_run<C>(
        &self,
        context: C,
        run: &RunMessages<T::Payload>,
    ) -> Ran<Self::Output, Self::Error>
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
            return Ran::split(SplitCause::Seen);
        }
        let Ok(session) = context.state(Registered::new(LifecycleAccess)) else {
            return Ran::split(SplitCause::Session);
        };
        let gate = session.holds().run_gate();
        gate.open_run();
        let _clear = Clear {
            handler: &self.inner,
            context: &context,
        };

        let (head, tail) = (run.head(), &run.messages()[1..]);
        let mut call_context = context.clone();
        let call = |context: &C, message: &ConsumerMessage<T::Payload>| {
            let call = self.inner.call(context.clone(), message.clone());
            call.instrument(message.span())
        };
        let first = match step::<T>(call(&call_context, head).await, gate) {
            Step::Next(output) => output,
            Step::Stop(stop, result) => {
                return stopped(&self.inner, call_context, stop, vec![result]).await;
            }
        };
        let mut rest = Vec::with_capacity(tail.len());
        let mut cut = None;
        for message in tail {
            cut = cut_before(run, gate);
            if cut.is_some() {
                break;
            }
            call_context = next_call(call_context).await;
            match step::<T>(call(&call_context, message).await, gate) {
                Step::Next(output) => rest.push(output),
                Step::Stop(stop, result) => {
                    let calls = once(Ok(first))
                        .chain(rest.into_iter().map(Ok))
                        .chain(once(result))
                        .collect();
                    return stopped(&self.inner, call_context, stop, calls).await;
                }
            }
        }

        let ran = rest.len() + 1;
        match self.inner.end(call_context.clone(), run, ran, first).await {
            Ok(first) => Ran::Ended {
                first,
                rest: Outputs(rest),
                cut,
            }
            .map(Some, DeduplicationError::Inner),
            ended @ Err(_) => {
                let stop = if abandons(&ended) {
                    Stop::Abandon
                } else {
                    Stop::Split(SplitCause::Phase)
                };
                let calls = once(ended).chain(rest.into_iter().map(Ok)).collect();
                stopped(&self.inner, call_context, stop, calls).await
            }
        }
    }

    /// No retry layer sits below the filter on the run path.
    fn abort_alert(&self) -> Option<&RetryAlert> {
        None
    }
}

impl<O> Outputs<O> {
    /// The count of outputs.
    pub(crate) fn len(&self) -> usize {
        self.0.len()
    }

    /// Maps each output into an outer layer's shape. The count stays.
    pub(crate) fn map<O2>(self, f: impl FnMut(O) -> O2) -> Outputs<O2> {
        Outputs(self.0.into_iter().map(f).collect())
    }
}

impl<O> From<Outputs<O>> for Vec<O> {
    fn from(outputs: Outputs<O>) -> Self {
        outputs.0
    }
}

impl<T: RunCall, C: EventContext> Drop for Clear<'_, T, C> {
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
    calls: Calls<T>,
) -> Ran<Option<T::Output>, DeduplicationError<T::Error>>
where
    T: RunCall,
    C: EventContext<Payload = T::Payload>,
{
    inner.abort(context).await;
    let ran = match stop {
        Stop::Abandon => Ran::Abandoned(calls),
        Stop::Split(cause) => Ran::Split(cause, calls),
    };
    ran.map(Some, DeduplicationError::Inner)
}

/// The cut before the next call of `run`, if any.
fn cut_before<P>(run: &RunMessages<P>, gate: RunGate<'_>) -> Option<Cut> {
    if run.draining() {
        Some(Cut::Draining)
    } else if gate.flush_due() {
        Some(Cut::Flush)
    } else if !gate.admits_call() {
        Some(Cut::Budget)
    } else {
        None
    }
}

/// What the fold does after one call.
enum Step<O, E> {
    /// The call's output settles its event, so the run goes on.
    Next(O),
    /// The result stops the run.
    Stop(Stop, Result<O, E>),
}

/// The step of the fold after a call returned `result`.
fn step<T: RunCall>(
    result: Result<T::Output, T::Error>,
    gate: RunGate<'_>,
) -> Step<T::Output, T::Error> {
    match result {
        result if abandons(&result) => Step::Stop(Stop::Abandon, result),
        result if gate.run_refused() => Step::Stop(Stop::Split(SplitCause::Commit), result),
        Ok(output) if T::settlement(Ok(&output)) == Settlement::Final => Step::Next(output),
        Ok(output) => Step::Stop(Stop::Split(SplitCause::Output), Ok(output)),
        Err(error) => Step::Stop(Stop::Split(SplitCause::Call), Err(error)),
    }
}
