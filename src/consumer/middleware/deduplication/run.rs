//! The dedup filter on the run path, and the fold of the run's calls.
//!
//! The filter reads every id of the run. A seen id splits the run, so each
//! message meets the single-event filter alone. The fold then calls the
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
//! Then the fold ends the attempt of the calls that ran, once.

use std::collections::VecDeque;
use std::future::ready;

use futures::{StreamExt, stream};
use tokio::task::coop::cooperative;
use tracing::Instrument;

use super::{DeduplicationError, DeduplicationHandler, DeduplicationStore};
use crate::batch::RunGate;
use crate::consumer::event_context::EventContext;
use crate::consumer::middleware::run::{
    Cut, Ran, RunCall, RunEnd, RunHandler, RunMessages, SplitCause, abandons,
};
use crate::consumer::middleware::{NextCall, Settlement};
use crate::state::descriptor::Registered;
use crate::state::session::LifecycleAccess;
use crate::state::session::sealed::StateLifecycle;

/// Empties the run's slots if the run's future drops before its end.
struct Clear<'a, T: RunCall, C: EventContext> {
    handler: &'a T,
    context: &'a C,
}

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
            return Ran::split(SplitCause::Gate("dedup"));
        }
        let Ok(session) = context.state(Registered::new(LifecycleAccess)) else {
            return Ran::split(SplitCause::Gate("session"));
        };
        let gate = session.holds().run_gate();
        gate.open_run();
        let _clear = Clear {
            handler: &self.inner,
            context: &context,
        };

        let mut calls = VecDeque::with_capacity(len);
        let mut call_context = context.clone();
        let mut end = RunEnd::Ended(None);
        for (index, message) in run.messages().iter().enumerate() {
            if index > 0 {
                if let Some(cut) = cut(run, gate) {
                    end = RunEnd::Ended(Some(cut));
                    break;
                }
                call_context = call_context.next_call().await;
            }
            let result = self
                .inner
                .call(call_context.clone(), message.clone())
                .instrument(message.span())
                .await;
            let stop = stop::<T>(&result, gate);
            calls.push_back(result);
            if let Some(stop) = stop {
                end = stop;
                break;
            }
        }

        let end = match (end, calls.pop_front()) {
            (RunEnd::Ended(cut), Some(Ok(first))) => {
                let ran = calls.len() + 1;
                let messages = &run.messages()[..ran];
                let ended = self
                    .inner
                    .end(call_context, messages, run.ids().list(ran), first)
                    .await;
                let end = match &ended {
                    Ok(_) => RunEnd::Ended(cut),
                    Err(_) if abandons(&ended) => RunEnd::Abandoned,
                    Err(_) => RunEnd::Split(SplitCause::Phase),
                };
                calls.push_front(ended);
                end
            }
            // A run always has a first call, so only a split or an abandon
            // comes here. An end without calls settles nothing, so it splits.
            (end, first) => {
                let end = match end {
                    RunEnd::Ended(_) => RunEnd::Split(SplitCause::Call),
                    end => end,
                };
                calls.extend(first);
                calls.rotate_right(usize::from(!calls.is_empty()));
                self.inner.abort(call_context).await;
                end
            }
        };
        Ran {
            calls: Vec::from(calls)
                .into_iter()
                .map(|result| result.map(Some).map_err(DeduplicationError::Inner))
                .collect(),
            end,
        }
    }
}

impl<T: RunCall, C: EventContext> Drop for Clear<'_, T, C> {
    fn drop(&mut self) {
        self.handler.clear(self.context);
    }
}

/// The cut before the next call of `run`, if any.
fn cut<P>(run: &RunMessages<P>, gate: RunGate<'_>) -> Option<Cut> {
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

/// How `result` of a call ends the run, if it does.
fn stop<T: RunCall>(result: &Result<T::Output, T::Error>, gate: RunGate<'_>) -> Option<RunEnd> {
    if abandons(result) {
        Some(RunEnd::Abandoned)
    } else if gate.run_refused() {
        Some(RunEnd::Split(SplitCause::Commit))
    } else if result.is_err() {
        Some(RunEnd::Split(SplitCause::Call))
    } else if T::settlement(result.as_ref()) == Settlement::Final {
        None
    } else {
        Some(RunEnd::Split(SplitCause::Output))
    }
}
