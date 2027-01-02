//! One retry timer covers a deferred run. Remove its prefix only after
//! the calls and their source commit.

use super::super::store::MessageDeferStore;
use super::{Completion, MessageDeferHandler, MessageDeferOutput};
use crate::consumer::event_context::EventContext;
use crate::consumer::middleware::defer::{decider::DeferralDecider, error::DeferError};
use crate::consumer::middleware::run::{
    FailedCall, Loaded, ReloadRun, Replay, RunHandler, RunOutcome, RunRecords, SplitCause,
};
use crate::consumer::middleware::{
    Many, One, abandon, abort, recovery_owns, settle, settle_with, split,
};
use crate::coordinator::Transactional;
use crate::error::{ClassifyError, ErrorCategory, RetryAlert, log_at};
use crate::loader::MessageLoader;
use crate::state::descriptor::Registered;
use crate::state::retry::DURABILITY_RETRY_DELAY;
use crate::state::session::{LifecycleAccess, sealed::StateLifecycle};
use crate::telemetry::event::TimerEventType;
use crate::timers::UncommittedTimer;
use crate::{EventIdentity, Key};
use futures::Stream;
use std::error::Error;
use tokio::time::sleep;
use tracing::{Instrument, error, warn};

/// A run of a deferred key splits, so each message queues behind the key's
/// deferred messages alone.
impl<T, M, L, D> RunHandler for MessageDeferHandler<T, M, L, D>
where
    T: RunHandler<Payload = L::Payload>,
    M: MessageDeferStore,
    L: MessageLoader + 'static,
    D: DeferralDecider,
    L::Payload: EventIdentity,
{
    async fn on_run<C>(
        &self,
        context: C,
        run: &mut RunRecords<Self::Payload>,
        tail: impl Stream<Item = Loaded<Self::Payload>> + Send,
    ) -> RunOutcome<Self::Output, Self::Error>
    where
        C: EventContext<Payload = Self::Payload>,
    {
        match self.store.is_deferred(run.key()).await {
            Ok(None) => {
                let ran = self.handler.on_run(context, run, tail).await;
                ran.map(MessageDeferOutput::Inner, DeferError::Handler)
            }
            _ => RunOutcome::Split(SplitCause::Deferred, Vec::new()),
        }
    }

    async fn reload<C, U>(&self, context: C, timer: U, attempt: &ReloadRun<'_>) -> Option<Replay<U>>
    where
        C: EventContext<Payload = T::Payload>,
        U: UncommittedTimer,
    {
        // The transaction decision for a timer can store only one reload id.
        let session = context.state(Registered::new(LifecycleAccess));
        if !session.is_ok_and(|session| !session.transactional().selected()) {
            return Some(Replay::Single(timer));
        }

        let key = timer.key().clone();
        let load = || self.load_head(&context, &key);
        let Some(head) = self.retry(&context, &key, attempt.alert, load).await else {
            timer.abort().await;
            return None;
        };
        let Some((head, count, id)) = head else {
            let (_, guard) = timer.into_inner();
            settle(self, context, One(guard, Ok(MessageDeferOutput::NoInner))).await;
            return None;
        };
        let offset = head.offset();
        let mut run = RunRecords::deferred(head, id, count.saturating_add(1), attempt);
        let demand_type = run.demand(0);
        let time = timer.time();
        let kind = timer.timer_type();
        let emit = |event| {
            if attempt.before.is_none() {
                self.sender
                    .emit_timer(event, key.clone(), time, kind, self.source.clone());
            }
        };
        if run.draining() {
            timer.abort().await;
            return None;
        }
        if attempt.limit > 1 {
            emit(TimerEventType::Dispatched { demand_type });
        }
        let tail = self.load_tail(&key, offset, attempt);
        let span = run.span();
        let result = self
            .handler
            .on_run(context.clone(), &mut run, tail)
            .instrument(span.clone())
            .await;
        span.record("run.length", run.records.len() as i64);
        for record in &run.records[1..] {
            span.follows_from(record.span().id());
        }
        run.record_length(match &result {
            RunOutcome::Ended(_, Some(stop)) => stop.label(),
            RunOutcome::Ended(_, None) => "complete",
            RunOutcome::Split(cause, _) => (*cause).into(),
            RunOutcome::Rerun(_) => "rerun",
            RunOutcome::Abandoned(_) => "abandoned",
        });
        context.uncancel();
        let failure = match &result {
            RunOutcome::Ended(outputs, _) => {
                outputs.discarded.as_ref().map(|e| (outputs.calls(), e))
            }
            RunOutcome::Split(SplitCause::CallFailed, calls)
            | RunOutcome::Abandoned(calls)
            | RunOutcome::Rerun(calls) => calls
                .iter()
                .enumerate()
                .find_map(|(i, call)| call.as_ref().err().map(|e| (i, e))),
            RunOutcome::Split(..) => None,
        };
        if let Some((index, error)) = failure {
            let record = &run.records[index];
            if matches!(result, RunOutcome::Abandoned(_)) && !context.is_shutdown() {
                log_at!(attempt.alert.once(), %key, topic = %record.topic(), partition = record.partition(),
                    offset = record.offset(), "Prosody abandoned the retry timer. It can fire again after restart. {error:#}");
            } else if error.classify_error() == ErrorCategory::Transient && !context.is_shutdown() {
                warn!(%key, topic = %self.topic, partition = self.partition, offset = record.offset(), "Prosody will retry the deferred message. {error:#}");
            }
            emit(TimerEventType::Failed {
                demand_type,
                error_category: error.classify_error(),
                exception: format!("{error:?}").into_boxed_str(),
            });
        } else if matches!(result, RunOutcome::Ended(..)) {
            emit(TimerEventType::Succeeded { demand_type });
        }

        self.finish(context, timer, run, attempt, count, result)
            .await
    }

    fn abort_alert(&self) -> Option<&RetryAlert> {
        self.handler.abort_alert()
    }
}

impl<T, M, L, D> MessageDeferHandler<T, M, L, D>
where
    M: MessageDeferStore,
    L: MessageLoader + 'static,
    D: DeferralDecider,
{
    /// Retire the trigger only after its replacement exists. A split gives
    /// the same trigger back to the partition for a fresh session.
    async fn finish<C, U>(
        &self,
        context: C,
        timer: U,
        run: RunRecords<L::Payload>,
        attempt: &ReloadRun<'_>,
        count: u32,
        result: RunOutcome<T::Output, T::Error>,
    ) -> Option<Replay<U>>
    where
        T: RunHandler<Payload = L::Payload>,
        L::Payload: EventIdentity,
        C: EventContext<Payload = L::Payload>,
        U: UncommittedTimer,
    {
        let key = timer.key().clone();
        let offset = run.records[0].offset();
        let (calls, shorter) = match result {
            RunOutcome::Ended(outputs, _) => {
                let ran = outputs.calls();
                let last = run.records[ran - 1].offset();
                let next = match &outputs.discarded {
                    Some(error) if error.classify_error() == ErrorCategory::Transient => {
                        Some(run.records[ran].offset())
                    }
                    Some(_) => None,
                    None => attempt
                        .before
                        .filter(|failed| failed.transient && failed.after == last)
                        .map(|failed| failed.offset),
                };
                drop(run);
                let delay = u32::from(next.is_some());
                let replace = || self.schedule_retry_timer(&context, delay);
                let Some(covered) = self.retry(&context, &key, attempt.alert, replace).await else {
                    abandon(&self.handler, context, abort([timer], outputs.results())).await;
                    return None;
                };
                let mut completion = Completion::new(covered, key, last);
                completion.retry = next;
                let (_, guard) = timer.into_inner();
                let hook = completion.finish(self, &context);
                let sources = Many(guard, outputs);
                settle_with(&self.handler, context.clone(), sources, hook).await;
                return None;
            }
            RunOutcome::Split(SplitCause::CallFailed, mut calls) => {
                if let Some(Err(error)) = calls.pop() {
                    drop(run);
                    let permanent = error.classify_error() == ErrorCategory::Permanent;
                    let replace = || async {
                        if permanent {
                            self.schedule_retry_timer(&context, 0).await
                        } else {
                            self.re_defer(&context, &key, count)
                                .await
                                .map(|(covered, _)| covered)
                        }
                    };
                    let covered = if recovery_owns(&context) {
                        None
                    } else {
                        self.retry(&context, &key, attempt.alert, replace).await
                    };
                    let Some(covered) = covered else {
                        abandon(&self.handler, context, abort([timer], [Err(error)])).await;
                        return None;
                    };
                    let (_, guard) = timer.into_inner();
                    if permanent {
                        error!(%key, offset, topic = %self.topic, partition = self.partition,
                            "Prosody rejected a deferred message. Check the payload and the handler error. {error:#}");
                        let hook = Completion::new(covered, key, offset).finish(self, &context);
                        let source = One(guard, Err(error));
                        settle_with(&self.handler, context.clone(), source, hook).await;
                    } else {
                        let result = Ok(MessageDeferOutput::Deferred(error));
                        settle(self, context, One(guard, result)).await;
                    }
                    return None;
                }
                (calls, None)
            }
            RunOutcome::Rerun(calls) => {
                let i = calls.len() - 1;
                let transient = calls[i]
                    .as_ref()
                    .is_err_and(|e| e.classify_error() == ErrorCategory::Transient);
                (
                    calls,
                    Some(FailedCall {
                        offset: run.records[i].offset(),
                        after: run.records[i - 1].offset(),
                        transient,
                    }),
                )
            }
            RunOutcome::Split(_, calls) if run.calls > 1 => (calls, None),
            RunOutcome::Abandoned(calls) | RunOutcome::Split(_, calls) => {
                drop(run);
                abandon(&self.handler, context, abort([timer], calls)).await;
                return None;
            }
        };
        drop(run);
        let [timer] = split(&self.handler, context, [timer], calls).await?;
        Some(Replay::Retry(timer, shorter))
    }

    /// Keep the original trigger until the replacement succeeds. Retry the
    /// write alone so a store outage cannot repeat a successful batch flush.
    async fn retry<R, E: ClassifyError + Error, F: Future<Output = Result<R, E>>>(
        &self,
        context: &impl EventContext,
        key: &Key,
        alert: &RetryAlert,
        mut step: impl FnMut() -> F,
    ) -> Option<R> {
        while !context.is_shutdown() {
            match step().await {
                Ok(value) => return Some(value),
                Err(_) if context.is_shutdown() => return None,
                Err(error) if error.classify_error() == ErrorCategory::Transient => {
                    warn!(%key, topic = %self.topic, partition = self.partition, "Prosody retries the deferred queue operation. {error:#}");
                    tokio::select! {
                        () = sleep(DURABILITY_RETRY_DELAY) => {}
                        () = context.on_shutdown() => return None,
                    }
                }
                Err(error) => {
                    log_at!(
                        alert.once(), %key, topic = %self.topic, partition = self.partition,
                        "Prosody cannot complete the deferred queue operation. Check the store and restart the partition. {error:#}"
                    );
                    return None;
                }
            }
        }
        None
    }
}
