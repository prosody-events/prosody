//! One run attempt of a fire of a deferred key's retry timer.
//!
//! The layer reads and loads the head as a single reload does. Then it gives
//! its inner run handler a [`ReloadRun`], and turns the outcome into one
//! result for the fire, or the reason that nothing settles.
//!
//! A run whose calls ended settles every call that ran. A later call that
//! failed with a transient error gets its failure record at once, through
//! the backoff timer of the fire. A failed head, after its one call, takes
//! the failure path of a single reload. A failed step of the layer that is
//! not transient abandons the fire. Each other outcome that settles nothing
//! runs the fire again: alone through `on_timer`, or as a shorter run that
//! ends before the message whose call failed. The answer marks each failed
//! step of the layer as [`DeferError::Fire`].

use std::error::Error as StdError;
use std::future::Future;
use std::ops::ControlFlow;

use tracing::{debug, info};

use super::reload::{FailedCall, Head, ReloadRun};
use super::{Completed, MessageDeferHandler, MessageDeferOutput, Reload};
use crate::consumer::DemandType;
use crate::consumer::event_context::EventContext;
use crate::consumer::middleware::FallibleHandler;
use crate::consumer::middleware::defer::decider::DeferralDecider;
use crate::consumer::middleware::defer::error::DeferError;
use crate::consumer::middleware::defer::message::store::MessageDeferStore;
use crate::consumer::middleware::run::{
    Again, Fire, FireHandler, Fired, Origin, Outputs, RunEnd, RunHandler, RunOutcome, RunSource,
    SplitCause, Stop, StopCause, record_length,
};
use crate::error::{ClassifyError, ErrorCategory, RetryAlert};
use crate::loader::MessageLoader;
use crate::timers::Trigger;
use crate::{EventIdentity, Key, Offset};

/// The outcome of the inner run handler for a reload run.
type Ran<'a, T, M, P, F, Fut> = RunOutcome<
    ReloadRun<'a, M, P, F, Fut>,
    <T as FallibleHandler>::Output,
    <T as FallibleHandler>::Error,
>;

/// The results of the calls of a run, in the shape of this layer.
type Calls<O, E, S, L> = Vec<Result<MessageDeferOutput<O, E>, DeferError<S, E, L, Completed>>>;

/// The answer of one run attempt of a fire of a [`MessageDeferHandler`].
type FiredBy<T, M, L> = Fired<
    MessageDeferOutput<<T as FallibleHandler>::Output, <T as FallibleHandler>::Error>,
    DeferError<
        <M as MessageDeferStore>::Error,
        <T as FallibleHandler>::Error,
        <L as MessageLoader>::Error,
        Completed,
    >,
>;

/// The message defer layer drives each fire as a reload run over its inner
/// run handler.
impl<T, M, L, D> FireHandler for MessageDeferHandler<T, M, L, D>
where
    T: RunHandler<Payload = L::Payload>,
    M: MessageDeferStore,
    L: MessageLoader + 'static,
    D: DeferralDecider,
    L::Payload: EventIdentity,
{
    async fn on_fire<C>(&self, context: C, fire: Fire<'_>) -> Fired<Self::Output, Self::Error>
    where
        C: EventContext<Payload = Self::Payload>,
    {
        mark_fired::<T, M, L>(self.reload_run(context, fire).await)
    }

    /// The outermost retry layer owns the alert.
    fn abort_alert(&self) -> Option<&RetryAlert> {
        None
    }
}

impl<T, M, L, D> MessageDeferHandler<T, M, L, D>
where
    T: FallibleHandler<Payload = L::Payload>,
    M: MessageDeferStore,
    L: MessageLoader + 'static,
    D: DeferralDecider,
    L::Payload: EventIdentity,
{
    /// One run attempt of `fire`, whose failed steps of the layer are not
    /// marked yet.
    async fn reload_run<C>(&self, context: C, fire: Fire<'_>) -> FiredBy<T, M, L>
    where
        T: RunHandler,
        C: EventContext<Payload = L::Payload>,
    {
        let trigger = fire.trigger;
        let key = &trigger.key;
        debug!(
            key = %key,
            scheduled_time = %trigger.time,
            topic = %self.topic,
            partition = self.partition,
            "The retry timer of a deferred key fired"
        );

        let (offset, retry_count) = match self.store.get_next_deferred_message(key).await {
            Ok(Some(head)) => head,
            Ok(None) => return self.orphan(key).await,
            Err(error) => return self.failed(key, Vec::new(), DeferError::Store(error)),
        };
        let record = match self
            .load_deferred_message(&context, key, offset, retry_count)
            .await
        {
            Ok(ControlFlow::Continue(record)) => record,
            Ok(ControlFlow::Break(output)) => return Fired::Settle(Ok(output)),
            Err(error) => return self.failed(key, Vec::new(), error),
        };
        let id = self.set_reload(&context, &record);
        let head = Head {
            record,
            id,
            retry_count,
        };

        let load = |offset| {
            self.loader
                .try_load_message(self.topic, self.partition, offset)
        };
        let run = ReloadRun::new(fire, head, &self.store, self.identity(), load);
        let demand = run.demand(0);
        let ran = self.handler.on_run(context.clone(), run).await;
        record_length(ran.run().given(), end(&ran), Origin::Reload);

        let fired = self
            .resolve(&context, key, (offset, retry_count), ran)
            .await;
        self.report(trigger, demand, &fired);
        fired
    }

    /// Deletes the key of a retry timer whose queue is empty.
    async fn orphan(&self, key: &Key) -> FiredBy<T, M, L> {
        debug!(
            key = %key,
            topic = %self.topic,
            partition = self.partition,
            "Prosody deletes a retry timer that has no deferred message"
        );
        match self.store.delete_key(key).await {
            Ok(()) => Fired::Settle(Ok(MessageDeferOutput::NoInner)),
            Err(error) => self.failed(key, Vec::new(), DeferError::Store(error)),
        }
    }

    /// Answers a run attempt of the fire of `key` after a step of this layer
    /// failed with `error`. Each of `results` and the error get `after_abort`.
    /// The marked error decides. A terminal error abandons the fire, so the
    /// trigger stays and fires again after redelivery. A transient error runs
    /// the fire as a single reload, whose retry loop repeats the step.
    fn failed(
        &self,
        key: &Key,
        mut results: Calls<T::Output, T::Error, M::Error, L::Error>,
        error: DeferError<M::Error, T::Error, L::Error, Completed>,
    ) -> FiredBy<T, M, L> {
        let error = error.in_fire();
        if error.classify_error() == ErrorCategory::Terminal {
            results.push(Err(error));
            return Fired::Abandoned(results);
        }
        debug!(
            key = %key,
            topic = %self.topic,
            partition = self.partition,
            "A step of a reload run failed: {error:#}. Prosody repeats the step in a single \
             reload."
        );
        results.push(Err(error));
        Fired::Again(results, Again::Alone)
    }

    /// Turns the outcome of the run of the head at `head`, an offset and its
    /// retry count, into the answer of the run attempt.
    async fn resolve<C, F, Fut>(
        &self,
        context: &C,
        key: &Key,
        head: (Offset, u32),
        ran: Ran<'_, T, M, L::Payload, F, Fut>,
    ) -> FiredBy<T, M, L>
    where
        C: EventContext<Payload = L::Payload>,
        Fut: Future,
    {
        match ran {
            RunOutcome::Ended {
                run,
                outputs,
                stop: None | Some(Stop::Cut(_)),
            } => {
                let (through, failed) = run.finish(&outputs);
                self.settle_run(context, key, through, failed, outputs, None)
                    .await
            }
            RunOutcome::Ended {
                run,
                outputs,
                stop: Some(Stop::Failed(error, discarded)),
            } => {
                let offset = run.call_offset(outputs.rest.len() + 1);
                let (through, failed) = run.finish_failed(&outputs, &error, &discarded);
                let category = error.classify_error();
                let exception = format!("{error:?}").into_boxed_str();
                let fired = self
                    .settle_run(context, key, through, failed, outputs, Some(error))
                    .await;
                if matches!(fired, Fired::Settle(_)) {
                    self.discarded(key, offset, category, exception);
                }
                fired
            }
            RunOutcome::Split {
                cause: SplitCause::CallFailed,
                results,
                ..
            } => match <[_; 1]>::try_from(results) {
                Ok([Err(error)]) => self.head_failed(context, key, head, error).await,
                Ok(results) => Fired::Again(inner(Vec::from(results)), Again::Alone),
                Err(results) => Fired::Again(inner(results), Again::Alone),
            },
            RunOutcome::Split { results, .. } => Fired::Again(inner(results), Again::Alone),
            RunOutcome::Rerun { run, results } => {
                let before = run.rerun(&results);
                Fired::Again(inner(results), Again::Shorter(before))
            }
            RunOutcome::Abandoned { results, .. } => Fired::Abandoned(inner(results)),
        }
    }

    /// Writes the retry timer for the run whose calls `outputs` completed the
    /// entries up to `through`, and returns the result that settles them. A
    /// `failed` call after them gets its backoff. A failed timer write
    /// settles nothing.
    async fn settle_run<C: EventContext>(
        &self,
        context: &C,
        key: &Key,
        through: Offset,
        failed: Option<FailedCall>,
        outputs: Outputs<T::Output>,
        discarded: Option<T::Error>,
    ) -> FiredBy<T, M, L> {
        let completed = match failed {
            Some(failed) => self.back_off(context, key, through, failed).await,
            None => self.cover(context, key, through).await,
        };
        match completed {
            Ok(completed) => Fired::Settle(Ok(MessageDeferOutput::Reloaded(Reload {
                outputs,
                discarded,
                completed,
            }))),
            Err(error) => {
                let Outputs { first, rest } = outputs;
                let calls = [first].into_iter().chain(rest).map(Ok);
                let results = calls.chain(discarded.map(Err)).collect();
                self.failed(key, inner(results), error)
            }
        }
    }

    /// The failure path of a single reload for a head whose one call failed
    /// with `error`. A failed defer write settles nothing.
    async fn head_failed<C>(
        &self,
        context: &C,
        key: &Key,
        (offset, retry_count): (Offset, u32),
        error: T::Error,
    ) -> FiredBy<T, M, L>
    where
        C: EventContext<Payload = L::Payload>,
    {
        let demand = DemandType::Failure {
            retry: retry_count.saturating_add(1),
        };
        let failed = self
            .handle_retry_failure(context, key, offset, retry_count, demand, error)
            .await;
        match failed {
            Ok(output) => Fired::Settle(Ok(output)),
            Err(error @ DeferError::Rejected(..)) => Fired::Settle(Err(error)),
            Err(error) => self.failed(key, Vec::new(), error),
        }
    }

    /// Reports the call at `offset` that the leaf discarded. A transient
    /// error gave it a failure record, and a permanent error runs it again as
    /// the head of a later fire.
    fn discarded(&self, key: &Key, offset: Offset, category: ErrorCategory, exception: Box<str>) {
        let demand = DemandType::Failure { retry: 1 };
        self.sender.message_failed(
            key.clone(),
            offset,
            demand,
            self.source.clone(),
            category,
            exception,
        );
        if category == ErrorCategory::Transient {
            info!(
                key = %key,
                offset = offset,
                topic = %self.topic,
                partition = self.partition,
                "A deferred message failed with a transient error in a run, so Prosody retries it \
                 later"
            );
        } else {
            debug!(
                key = %key,
                offset = offset,
                topic = %self.topic,
                partition = self.partition,
                "A deferred message failed in a run, so Prosody runs it again as the head of the \
                 queue"
            );
        }
    }

    /// Emits the timer events of a run attempt that resolves its firing: a
    /// result that settles after a call, or an attempt that a terminal
    /// handler error abandoned. Any other attempt emits none, because a later
    /// attempt resolves the firing. A failed step of the layer abandons the
    /// fire before it resolves, so the fire after redelivery reports it.
    fn report(&self, trigger: &Trigger, demand: DemandType, fired: &FiredBy<T, M, L>) {
        let error = match fired {
            Fired::Settle(Ok(MessageDeferOutput::Reloaded(_))) => None,
            Fired::Settle(
                Ok(MessageDeferOutput::Deferred(error)) | Err(DeferError::Rejected(error, _)),
            ) => Some(error),
            Fired::Abandoned(results) => {
                let Some(error) = results.iter().find_map(|result| match result {
                    Err(DeferError::Handler(error))
                        if error.classify_error() == ErrorCategory::Terminal =>
                    {
                        Some(error)
                    }
                    _ => None,
                }) else {
                    return;
                };
                Some(error)
            }
            Fired::Settle(_) | Fired::Again(..) => return,
        };
        self.timer_dispatched(trigger, demand);
        self.timer_result(trigger, demand, error);
    }
}

/// How a reload run ended, for the run length metric.
fn end<R, O, E>(ran: &RunOutcome<R, O, E>) -> RunEnd {
    match ran {
        RunOutcome::Ended { stop: None, .. } => RunEnd::Complete,
        RunOutcome::Ended {
            stop: Some(Stop::Cut(cut)),
            ..
        } => RunEnd::Stopped(StopCause::Cut(*cut)),
        RunOutcome::Ended {
            stop: Some(Stop::Failed(..)),
            ..
        } => RunEnd::Stopped(StopCause::Discarded),
        RunOutcome::Split { cause, .. } => RunEnd::Split(*cause),
        RunOutcome::Rerun { .. } => RunEnd::Rerun,
        RunOutcome::Abandoned { .. } => RunEnd::Abandoned,
    }
}

/// Marks each failed step of the layer in the answer `fired` as a step of the
/// fire. This is the one exit of a run attempt, so no step leaves unmarked.
pub(super) fn mark_fired<T, M, L>(fired: FiredBy<T, M, L>) -> FiredBy<T, M, L>
where
    T: FallibleHandler,
    M: MessageDeferStore,
    L: MessageLoader,
{
    let mark = |results: Calls<T::Output, T::Error, M::Error, L::Error>| {
        results
            .into_iter()
            .map(|result| result.map_err(DeferError::in_fire))
            .collect()
    };
    match fired {
        Fired::Settle(result) => Fired::Settle(result.map_err(DeferError::in_fire)),
        Fired::Again(results, again) => Fired::Again(mark(results), again),
        Fired::Abandoned(results) => Fired::Abandoned(mark(results)),
    }
}

/// The results of the inner calls, in the shape of this layer.
fn inner<O, E, S, L>(results: Vec<Result<O, E>>) -> Calls<O, E, S, L>
where
    S: StdError + ClassifyError + Send + Sync + 'static,
    E: StdError + ClassifyError + Send,
    L: StdError + ClassifyError + Send + Sync + 'static,
{
    results
        .into_iter()
        .map(|result| {
            result
                .map(MessageDeferOutput::Inner)
                .map_err(DeferError::Handler)
        })
        .collect()
}
