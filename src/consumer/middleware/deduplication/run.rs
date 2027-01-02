//! The dedup filter on the run path, and the fold of the run's calls.
//!
//! A known ID or read error splits a live run. A reload checks the head
//! alone. A known head retires without another call. A later known or
//! unreadable ID ends the prefix before that record.
//!
//! Each call reads the writes of earlier calls. A terminal error abandons
//! the run. If a later call fails, the leaf discards it or the partition
//! retries the earlier calls in a fresh session. A whole checkpoint can
//! already have recorded their IDs.
//!
//! A batch limit, drain, earlier failure or timeout budget can cut a run.
//! The leaf ends the accepted prefix once and aborts an unfinished attempt.

use std::future::ready;
use std::iter::once;
use std::time::Duration;

use futures::{Stream, StreamExt, stream};
use tokio::task::coop::cooperative;
use tokio::time::{Instant, sleep};
use tracing::Instrument;

use super::{DeduplicationError, DeduplicationHandler, DeduplicationStore};
use crate::batch::RunView;
use crate::consumer::DemandType;
use crate::consumer::event_context::EventContext;
use crate::consumer::message::ConsumerRecord;
use crate::consumer::middleware::run::{
    CallHandler, Cut, Loaded, RunHandler, RunIds, RunOutcome, RunRecords, SplitCause, abandons,
};
use crate::consumer::middleware::{FallibleHandler, Settlement, next_call};
use crate::consumer::partition::{RunBuf, ShutdownPhase};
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
    async fn on_run<C>(
        &self,
        context: C,
        run: &mut RunRecords<T::Payload>,
        tail: impl Stream<Item = Loaded<T::Payload>> + Send,
    ) -> RunOutcome<Self::Output, Self::Error>
    where
        C: EventContext<Payload = T::Payload>,
    {
        if let Some(stop) = filter(run, &self.store).await {
            return stop;
        }
        let reload = matches!(run.demand(0), DemandType::Failure { .. });
        let Ok(session) = context.state(Registered::new(LifecycleAccess)) else {
            return RunOutcome::Split(SplitCause::NoSession, Vec::new());
        };
        let gate = session.attempt_view().run_view();
        gate.open_run(&run.ids);
        let _clear = ClearOnDrop {
            handler: &self.inner,
            context: &context,
        };

        let call = |record: &ConsumerRecord<T::Payload>, demand| {
            let call = self.inner.call(context.clone(), record.clone(), demand);
            call.instrument(record.span())
        };
        let stop = |halt, result| halted(&self.inner, context.clone(), halt, vec![result]);
        let first = match step::<T>(call(&run.records[0], run.demand(0)).await) {
            AfterCall::Next(output) => output,
            AfterCall::Abandon(result) => return stop(Halt::Abandon, result).await,
            AfterCall::Errored(error) => {
                return stop(Halt::Split(SplitCause::CallFailed), Err(error)).await;
            }
            AfterCall::Unsettled(output) => {
                return stop(Halt::Split(SplitCause::Bypassed), Ok(output)).await;
            }
        };
        if reload && cut_before(run, 1, gate).is_none() {
            let start = Instant::now();
            extend(run, tail, &self.store, gate.admission_budget()).await;
            gate.extend_run(&run.ids, start.elapsed());
        }
        let mut rest = Vec::with_capacity(run.calls.min(run.records.len()) - 1);
        let mut cut = None;
        let mut failed = None;
        for index in 1..run.records.len() {
            cut = cut_before(run, index, gate);
            if cut.is_some() {
                break;
            }
            next_call(&context).await;
            if run.draining() {
                cut = Some(Cut::Draining);
                break;
            }
            let (halt, result) = match step::<T>(call(&run.records[index], run.demand(index)).await)
            {
                AfterCall::Next(output) => {
                    rest.push(output);
                    continue;
                }
                AfterCall::Abandon(result) => (Halt::Abandon, result),
                AfterCall::Unsettled(output) => (Halt::Rerun, Ok(output)),
                AfterCall::Errored(error) => match self.inner.discard(context.clone()).await {
                    Some(discarded) => {
                        failed = Some((error, discarded));
                        break;
                    }
                    None => (Halt::Rerun, Err(error)),
                },
            };
            let calls = once(Ok(first))
                .chain(rest.into_iter().map(Ok))
                .chain(once(result))
                .collect();
            return halted(&self.inner, context.clone(), halt, calls).await;
        }

        let ran = rest.len() + 1;
        match self.inner.end(context.clone(), run, ran, first).await {
            Ok(first) => {
                let ended = RunOutcome::ended(first, rest, cut, failed);
                RunOutcome::map(ended, Some, DeduplicationError::Inner)
            }
            ended @ Err(_) => {
                let halt = if abandons(&ended) {
                    Halt::Abandon
                } else if reload && ran == 1 && failed.is_none() {
                    Halt::Split(SplitCause::CallFailed)
                } else {
                    Halt::Split(SplitCause::EndFailed)
                };
                let failed = failed.map(|(error, _)| Err(error));
                let calls = once(ended)
                    .chain(rest.into_iter().map(Ok))
                    .chain(failed)
                    .collect();
                halted(&self.inner, context.clone(), halt, calls).await
            }
        }
    }

    /// No retry layer sits below the filter on the run path.
    fn abort_alert(&self) -> Option<&RetryAlert> {
        None
    }
}

async fn filter<P, O, E>(
    run: &RunRecords<P>,
    store: &impl DeduplicationStore,
) -> Option<RunOutcome<Option<O>, DeduplicationError<E>>> {
    if matches!(run.demand(0), DemandType::Failure { .. }) {
        return match store.exists(run.ids.head()).await {
            Ok(true) => Some(RunOutcome::ended(None, Vec::new(), None, None)),
            Err(error) => {
                let error = DeduplicationError::Store(Box::new(error));
                Some(RunOutcome::Split(SplitCause::CallFailed, vec![Err(error)]))
            }
            Ok(false) if run.draining() => Some(RunOutcome::Abandoned(Vec::new())),
            Ok(false) => None,
        };
    }
    stream::iter(run.ids.iter())
        .map(|id| cooperative(store.exists(id)))
        .buffer_unordered(run.records.len())
        .any(|exists| ready(!matches!(exists, Ok(false))))
        .await
        .then(|| RunOutcome::Split(SplitCause::Dedup, Vec::new()))
}

/// Keep each verified record even if a later read stalls. Optional reads
/// share one deadline and must leave time for another call.
async fn extend<P>(
    run: &mut RunRecords<P>,
    tail: impl Stream<Item = Loaded<P>>,
    store: &impl DeduplicationStore,
    budget: Duration,
) {
    let reads = tail
        .map(|(record, id)| async move {
            let known = cooperative(store.exists(id)).await;
            (record, id, known)
        })
        .buffered(run.calls);
    let mut reads = std::pin::pin!(reads);
    let mut later = RunBuf::new();
    let mut shutdown = run.shutdown.clone();
    let mut deadline = std::pin::pin!(sleep(budget.min(Duration::from_millis(50))));
    loop {
        tokio::select! {
            biased;
            _ = shutdown.wait_for(|phase| *phase >= ShutdownPhase::Draining) => break,
            () = &mut deadline => break,
            next = reads.next() => {
                let Some((record, id, Ok(false))) = next else { break };
                if id == run.ids.head() || later.contains(&id) {
                    break;
                }
                if later.is_empty() {
                    later.reserve_exact(run.calls - 1);
                    run.records.reserve_exact(run.calls - 1);
                }
                later.push(id);
                run.records.push(record);
            }
        }
    }
    debug_assert_eq!(
        run.records.len(),
        later.len() + 1,
        "Each record needs an ID"
    );
    run.ids = RunIds::of(run.ids.head(), &later);
}

impl<T: CallHandler, C: EventContext> Drop for ClearOnDrop<'_, T, C> {
    fn drop(&mut self) {
        self.handler.clear(self.context);
    }
}

/// Aborts the batch objects of a run that `halt` ends before its end, or
/// after a failed end, and returns how the run ended.
async fn halted<T, C>(
    inner: &T,
    context: C,
    halt: Halt,
    calls: Calls<T>,
) -> RunOutcome<Option<T::Output>, DeduplicationError<T::Error>>
where
    T: CallHandler,
    C: EventContext<Payload = T::Payload>,
{
    inner.abort(context).await;
    let ran = match halt {
        Halt::Abandon => RunOutcome::Abandoned(calls),
        Halt::Split(cause) => RunOutcome::Split(cause, calls),
        Halt::Rerun => RunOutcome::Rerun(calls),
    };
    ran.map(Some, DeduplicationError::Inner)
}

/// The cut before call `index` of `run`, if any.
fn cut_before<P>(run: &RunRecords<P>, index: usize, gate: RunView<'_>) -> Option<Cut> {
    if index >= run.calls {
        Some(Cut::Failed)
    } else if run.draining() {
        Some(Cut::Draining)
    } else if gate.at_limit() {
        Some(Cut::Limit)
    } else if gate.admission_budget().is_zero() {
        Some(Cut::Timeout)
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
