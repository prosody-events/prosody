//! One retry timer covers a deferred run. Remove its prefix only after
//! the calls and their source commit.

use super::super::store::MessageDeferStore;
use super::{Completion, MessageDeferHandler, MessageDeferOutput};
use crate::consumer::Keyed;
use crate::consumer::event_context::EventContext;
use crate::consumer::middleware::deduplication::{DedupIdentity, dedup_uuid_for_record};
use crate::consumer::middleware::defer::{decider::DeferralDecider, error::DeferError};
use crate::consumer::middleware::run::{
    FailedCall, ReloadRun, Replay, RunHandler, RunOutcome, RunRecords, SplitCause, Tail,
};
use crate::consumer::middleware::{
    Many, One, Settlement, abandon, abort, recovery_owns, settle, settle_with, split,
};
use crate::coordinator::Transactional;
use crate::error::{ClassifyError, ErrorCategory, RetryAlert, log_at};
use crate::loader::MessageLoader;
use crate::state::descriptor::Registered;
use crate::state::retry::DURABILITY_RETRY_DELAY;
use crate::state::session::{LifecycleAccess, sealed::StateLifecycle};
use crate::telemetry::event::TimerEventType;
use crate::timers::UncommittedTimer;
use crate::{EventIdentity, Key, Offset};
use futures::{StreamExt, stream};
use std::error::Error;
use tokio::task::coop::cooperative;
use tokio::time::sleep;
use tracing::{error, warn};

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
        tail: impl Future<Output = Tail<Self::Payload>> + Send,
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
        let Some(head) = retry(&context, load).await else {
            timer.abort().await;
            return None;
        };
        let Some((head, count, id)) = head else {
            let (_, guard) = timer.into_inner();
            settle(self, context, One(guard, Ok(MessageDeferOutput::NoInner))).await;
            return None;
        };
        let offset = head.offset();
        let mut run = RunRecords::deferred(
            head,
            id,
            count.saturating_add(1),
            attempt.limit,
            attempt.shutdown.clone(),
        );
        let demand_type = run.demand(0);
        let time = timer.time();
        let kind = timer.timer_type();
        let emit = |event| {
            self.sender
                .emit_timer(event, key.clone(), time, kind, self.source.clone());
        };
        if run.draining() {
            timer.abort().await;
            return None;
        }
        if attempt.limit > 1 && attempt.before.is_none() {
            emit(TimerEventType::Dispatched { demand_type });
        }
        let result = if attempt.limit == 1 {
            let call = self.call_record(context.clone(), run.records[0].clone(), demand_type);
            match call.await {
                Ok(output) => RunOutcome::ended(output, Vec::new(), None, None),
                Err(error)
                    if error.classify_error() == ErrorCategory::Terminal
                        || (error.classify_error() == ErrorCategory::Permanent
                            && T::settlement(Err(&error)) == Settlement::Bypassed) =>
                {
                    RunOutcome::Abandoned(vec![Err(error)])
                }
                Err(error) => RunOutcome::Split(SplitCause::CallFailed, vec![Err(error)]),
            }
        } else {
            let tail = tail(self, &key, offset, attempt, self.identity());
            self.handler.on_run(context.clone(), &mut run, tail).await
        };
        context.uncancel();
        let error = match &result {
            RunOutcome::Ended(outputs, _) => outputs.discarded.as_ref(),
            RunOutcome::Split(SplitCause::CallFailed, calls) | RunOutcome::Abandoned(calls) => {
                calls.iter().find_map(|call| call.as_ref().err())
            }
            RunOutcome::Rerun(_) | RunOutcome::Split(..) => None,
        };
        if let Some(error) = error {
            if matches!(result, RunOutcome::Abandoned(_)) && !context.is_shutdown() {
                log_at!(attempt.alert.once(), %key, offset, "Prosody abandoned the retry timer. It can fire again after restart. {error:#}");
            }
            emit(TimerEventType::Failed {
                demand_type,
                error_category: error.classify_error(),
                exception: format!("{error:?}").into_boxed_str(),
            });
        } else if matches!(result, RunOutcome::Ended(..)) {
            emit(TimerEventType::Succeeded { demand_type });
        }

        finish(self, context, timer, run, attempt.before, count, result).await
    }

    fn abort_alert(&self) -> Option<&RetryAlert> {
        self.handler.abort_alert()
    }
}

/// Retire the trigger only after its replacement exists. A split gives
/// the same trigger back to the partition for a fresh session.
async fn finish<T, M, L, D, C, U>(
    handler: &MessageDeferHandler<T, M, L, D>,
    context: C,
    timer: U,
    run: RunRecords<L::Payload>,
    before: Option<FailedCall>,
    count: u32,
    result: RunOutcome<T::Output, T::Error>,
) -> Option<Replay<U>>
where
    T: RunHandler<Payload = L::Payload>,
    M: MessageDeferStore,
    L: MessageLoader + 'static,
    D: DeferralDecider,
    L::Payload: EventIdentity,
    C: EventContext<Payload = L::Payload>,
    U: UncommittedTimer,
{
    let key = timer.key().clone();
    let offset = run.records[0].offset();
    let (calls, shorter) = match result {
        RunOutcome::Ended(outputs, _) => {
            let ran = outputs.calls();
            let mut completion = Completion::new(key.clone(), offset);
            completion.last = run.records[ran - 1].offset();
            completion.retry = match &outputs.discarded {
                Some(error) if error.classify_error() == ErrorCategory::Transient => {
                    Some(run.records[ran].offset())
                }
                Some(_) => None,
                None => before
                    .filter(|failed| failed.transient && failed.after == completion.last)
                    .map(|failed| failed.offset),
            };
            drop(run);
            let delay = u32::from(completion.retry.is_some());
            let replace = || handler.schedule_retry_timer(&context, delay);
            if retry(&context, replace).await.is_none() {
                abandon(&handler.handler, context, abort([timer], outputs.results())).await;
                return None;
            }
            let (_, guard) = timer.into_inner();
            let hook = completion.finish(handler, &context);
            let sources = Many(guard, outputs);
            settle_with(&handler.handler, context.clone(), sources, hook).await;
            return None;
        }
        RunOutcome::Split(SplitCause::CallFailed, mut calls) => {
            if let Some(Err(error)) = calls.pop() {
                drop(run);
                let permanent = error.classify_error() == ErrorCategory::Permanent;
                let replace = || async {
                    if permanent {
                        handler.schedule_retry_timer(&context, 0).await
                    } else {
                        handler.re_defer(&context, &key, count).await.map(drop)
                    }
                };
                if recovery_owns(&context) || retry(&context, replace).await.is_none() {
                    abandon(&handler.handler, context, abort([timer], [Err(error)])).await;
                    return None;
                }
                let (_, guard) = timer.into_inner();
                if permanent {
                    error!(%key,offset,"Prosody rejected a deferred message. {error:#}");
                    let hook = Completion::new(key, offset).finish(handler, &context);
                    let source = One(guard, Err(error));
                    settle_with(&handler.handler, context.clone(), source, hook).await;
                } else {
                    let result = Ok(MessageDeferOutput::Deferred(error));
                    settle(handler, context, One(guard, result)).await;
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
        RunOutcome::Split(_, calls) => (calls, None),
        RunOutcome::Abandoned(calls) => {
            abandon(&handler.handler, context, abort([timer], calls)).await;
            return None;
        }
    };
    drop(run);
    let [timer] = split(&handler.handler, context, [timer], calls).await?;
    Some(Replay::Retry(timer, shorter))
}

/// Keep the original trigger until the replacement succeeds. Retry the
/// write alone so a store outage cannot repeat a successful batch flush.
async fn retry<R, E: ClassifyError + Error, F: Future<Output = Result<R, E>>>(
    context: &impl EventContext,
    mut step: impl FnMut() -> F,
) -> Option<R> {
    while !context.is_shutdown() {
        match step().await {
            Ok(value) => return Some(value),
            Err(error) if error.classify_error() == ErrorCategory::Transient => {
                warn!("Prosody retries the deferred queue operation. {error:#}");
                tokio::select! {
                    () = sleep(DURABILITY_RETRY_DELAY) => {}
                    () = context.on_shutdown() => return None,
                }
            }
            Err(error) => {
                error!("Prosody cannot complete the deferred queue operation. {error:#}");
                return None;
            }
        }
    }
    None
}

/// A later load never waits for capacity. The first unavailable entry
/// ends the prefix and remains in the queue.
async fn tail<T, M, L, D>(
    handler: &MessageDeferHandler<T, M, L, D>,
    key: &Key,
    head: Offset,
    attempt: &ReloadRun<'_>,
    identity: DedupIdentity<'_>,
) -> Tail<L::Payload>
where
    M: MessageDeferStore,
    L: MessageLoader,
    D: DeferralDecider,
    L::Payload: EventIdentity,
{
    let limit = attempt.limit - 1;
    let mut records = Tail::new();
    let offsets = match handler.store.offsets_after(key, head, limit).await {
        Ok(offsets) => offsets,
        Err(error) => {
            warn!(%key,"Prosody cannot read later offsets: {error}. Prosody retries only the head.");
            return records;
        }
    };
    records.reserve_exact(offsets.len().min(limit));
    let mut loads = stream::iter(
        offsets
            .iter()
            .copied()
            .take(limit)
            .take_while(|&offset| attempt.before.is_none_or(|failed| offset < failed.offset)),
    )
    .map(|offset| {
        cooperative(
            handler
                .loader
                .try_load_message(handler.topic, handler.partition, offset),
        )
    })
    .buffered(limit);
    while let Some(Ok(record)) = loads.next().await {
        if record.key() != key || record.offset() != offsets[records.len()] {
            break;
        }
        let id = dedup_uuid_for_record(identity, &record);
        records.push((record, id));
    }
    records
}
