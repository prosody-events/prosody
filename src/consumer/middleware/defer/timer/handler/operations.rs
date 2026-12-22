use std::sync::Arc;

use tracing::{Instrument, debug, error, info};

use super::super::context::TimerDeferContext;
use super::super::replacement::{Replacement, ReplacementError, stop};
use super::super::store::{Selected, TimerDeferStore};
use super::{TimerDeferHandler, TimerDeferOutput};
use crate::Key;
use crate::consumer::DemandType;
use crate::consumer::event_context::EventContext;
use crate::consumer::middleware::defer::calculate_backoff;
use crate::consumer::middleware::defer::decider::DeferralDecider;
use crate::consumer::middleware::defer::error::DeferError;
use crate::consumer::middleware::{FallibleHandler, recovery_owns};
use crate::error::{ClassifyError, ErrorCategory};
use crate::state::TimerEventRef;
use crate::state::session::{MarkerAccessExt, Reload};
use crate::telemetry::event::TimerEventType;
use crate::timers::datetime::{CompactDateTime, CompactDateTimeError};
use crate::timers::{TimerType, Trigger};

/// Once the move starts, the fired retry can be stale. A failed or
/// cancelled write must stop dispatch until recovery reads the slot.
struct RetryMove<'a, C: EventContext>(Option<&'a C>);

impl<C: EventContext> Drop for RetryMove<'_, C> {
    fn drop(&mut self) {
        if let Some(context) = self.0 {
            stop(context);
        }
    }
}

impl<T, S, D> TimerDeferHandler<T, S, D>
where
    T: FallibleHandler,
    S: TimerDeferStore,
    D: DeferralDecider,
{
    /// Append a timer behind a deferred key, or dispatch it and defer
    /// on an eligible transient failure.
    pub(super) async fn handle_application_timer<C>(
        &self,
        context: C,
        trigger: Trigger,
        demand_type: DemandType,
    ) -> Result<TimerDeferOutput<T::Output, T::Error>, DeferError<S::Error, T::Error>>
    where
        C: EventContext<Payload = T::Payload>,
    {
        if let Some((head, retry_count)) = self
            .store
            .head(&trigger.key)
            .await
            .map_err(DeferError::Store)?
        {
            return self
                .append_to_deferred_queue(&context, &trigger, head, retry_count)
                .await;
        }

        let wrapped =
            TimerDeferContext::new(context.clone(), self.store.clone(), trigger.key.clone());
        let error = match wrapped
            .run(|context| self.handler.on_timer(context, trigger.clone(), demand_type))
            .await
        {
            Ok(output) => return Ok(TimerDeferOutput::Inner(output)),
            Err(error) => error,
        };

        if recovery_owns(&context) || !matches!(error.classify_error(), ErrorCategory::Transient) {
            return Err(DeferError::Handler(error));
        }

        let enabled = self.config.enabled;
        let should_defer = self.decider.should_defer();

        if enabled && should_defer {
            return self.defer_first_timer(context, &trigger, error).await;
        }

        debug!(
            key = %trigger.key,
            time = %trigger.time,
            topic = %self.topic,
            partition = self.partition,
            enabled,
            should_defer,
            "Prosody does not defer the timer"
        );
        Err(DeferError::Handler(error))
    }

    /// V5 could append a future timer behind a deferred timer. An early
    /// retry moves only the wakeup. The delivery and its count stay intact.
    async fn due<C: EventContext>(
        &self,
        context: &C,
        key: &Key,
    ) -> Result<Option<Selected>, DeferError<S::Error, T::Error>> {
        let selected = self
            .store
            .get_next_deferred_timer(key)
            .await
            .map_err(|error| {
                if error.classify_error() == ErrorCategory::Transient {
                    return DeferError::Store(error);
                }
                stop(context);
                DeferError::Timer(Box::new(ReplacementError::Store(error)))
            })?;
        let Some(selected) = selected else {
            return Ok(None);
        };
        let now = CompactDateTime::now().inspect_err(|_| stop(context))?;
        if selected.trigger.time <= now {
            return super::transfer::finish(&self.store, context, selected)
                .await
                .map(Some);
        }

        move_retry(context, selected.trigger.time)
            .await
            .map_err(|error| DeferError::Timer(Box::new(error)))?;
        Ok(None)
    }

    /// Handles a `DeferredTimer` retry event.
    pub(super) async fn handle_deferred_timer<C>(
        &self,
        context: C,
        trigger: Trigger,
        demand: DemandType,
    ) -> Result<TimerDeferOutput<T::Output, T::Error>, DeferError<S::Error, T::Error>>
    where
        C: EventContext<Payload = T::Payload>,
    {
        let key = &trigger.key;

        let Some(selected) = self.due(&context, key).await? else {
            return Ok(TimerDeferOutput::NoInner);
        };

        // The retry uses the send source of the selected application timer.
        let marker = context.marker_identity().map_err(|error| {
            stop(&context);
            DeferError::Timer(Box::new(error))
        })?;
        let timer = &selected.trigger;
        marker.set_reload(Reload::Timer(TimerEventRef::new(
            timer.timer_type,
            timer.time,
            timer.tag,
        )));
        marker.set_remaining(selected.remaining());
        let retry_count = selected.retry_count;
        let stored_trigger = timer.clone();
        let replacement = Arc::new(Replacement::new(selected));
        let context = TimerDeferContext::reloading(
            context,
            self.store.clone(),
            key.clone(),
            replacement.clone(),
        );

        let demand = demand.retried(retry_count.saturating_add(1));

        // Emit dispatched for the DeferredTimer that actually fired.
        self.sender.timer_dispatched(
            trigger.key.clone(),
            trigger.time,
            trigger.timer_type,
            demand,
            self.source.clone(),
        );

        let original_time = stored_trigger.time;
        let span = stored_trigger.span();
        let result = context
            .clone()
            .run(|context| self.handler.on_timer(context, stored_trigger, demand))
            .instrument(span)
            .await;
        if recovery_owns(&context) {
            return result
                .map(TimerDeferOutput::Inner)
                .map_err(DeferError::Handler);
        }

        let failed = result.as_ref().err().map(ClassifyError::classify_error);
        let uncertain = |error: ReplacementError<S::Error>| {
            stop(&context);
            DeferError::Timer(Box::new(error))
        };

        // Even a handler that ignored a failed commit must stop on an
        // uncertain write. Recovery reads the actual row.
        if matches!(
            failed,
            Some(ErrorCategory::Transient | ErrorCategory::Terminal)
        ) {
            replacement.scheduled().map_err(uncertain)?;
        } else {
            let completion = replacement
                .finish(
                    self.next_retry_time(0)?,
                    failed.is_some() || marker.rejected(),
                )
                .map_err(uncertain)?;
            #[cfg(test)]
            if marker.timer_key().is_none() {
                self.commit_mock(&context, &completion).await?;
            }
            marker.set_completion(completion);
        }

        let output = match result {
            Ok(output) => output,
            Err(error) => {
                return self
                    .handle_retry_failure(
                        &context,
                        &trigger,
                        original_time,
                        retry_count,
                        demand,
                        error,
                    )
                    .await;
            }
        };

        self.succeeded(&trigger, original_time, retry_count, demand);
        Ok(TimerDeferOutput::Inner(output))
    }

    fn succeeded(
        &self,
        trigger: &Trigger,
        original_time: CompactDateTime,
        retry_count: u32,
        demand: DemandType,
    ) {
        self.sender.timer_succeeded(
            trigger.key.clone(),
            trigger.time,
            trigger.timer_type,
            demand,
            self.source.clone(),
        );

        info!(
            key = %trigger.key,
            original_time = %original_time,
            retry_count = retry_count,
            topic = %self.topic,
            partition = self.partition,
            "A deferred timer succeeded on retry"
        );
    }

    /// Defers a timer for the first time after the inner handler returned a
    /// transient error.
    ///
    /// Returns [`TimerDeferOutput::Deferred`] carrying the inner error so the
    /// apply hooks can drive `after_abort(Err(inner_err))` on the inner: the
    /// inner's prior dispatch is being rolled back even though our defer
    /// marker commits.
    pub(super) async fn defer_first_timer<C>(
        &self,
        context: C,
        trigger: &Trigger,
        inner_err: T::Error,
    ) -> Result<TimerDeferOutput<T::Output, T::Error>, DeferError<S::Error, T::Error>>
    where
        C: EventContext<Payload = T::Payload>,
    {
        self.schedule_retry_timer(&context, 0).await?;

        self.store
            .defer_first_timer(trigger)
            .await
            .map_err(DeferError::Store)?;

        info!(
            key = %trigger.key,
            time = %trigger.time,
            topic = %self.topic,
            partition = self.partition,
            "Prosody deferred the timer and retries it later"
        );

        Ok(TimerDeferOutput::Deferred(inner_err))
    }

    /// Arm the retry before the append. A timer that arrives before a
    /// future head could expire before the old retry fires.
    async fn append_to_deferred_queue<C>(
        &self,
        context: &C,
        trigger: &Trigger,
        head: CompactDateTime,
        retry_count: u32,
    ) -> Result<TimerDeferOutput<T::Output, T::Error>, DeferError<S::Error, T::Error>>
    where
        C: EventContext<Payload = T::Payload>,
    {
        let scheduled = context
            .scheduled(TimerType::DeferredTimer)
            .await
            .map_err(|e| DeferError::Timer(Box::new(e)))?;

        let now = CompactDateTime::now()?;
        if head > now && scheduled.iter().all(|time| *time > now) {
            move_retry(context, now)
                .await
                .map_err(|error| DeferError::Timer(Box::new(error)))?;
        } else if scheduled.is_empty() {
            self.schedule_retry_timer(context, retry_count).await?;
            info!(
                key = %trigger.key,
                time = %trigger.time,
                retry_count = retry_count,
                topic = %self.topic,
                partition = self.partition,
                "Prosody scheduled a missing retry timer for a deferred key"
            );
        }

        self.store
            .defer_additional_timer(trigger)
            .await
            .map_err(DeferError::Store)?;

        debug!(
            key = %trigger.key,
            time = %trigger.time,
            topic = %self.topic,
            partition = self.partition,
            "Prosody deferred the timer, because its key already has deferred timers"
        );

        Ok(TimerDeferOutput::NoInner)
    }

    /// Move the retry before the count write so the queue keeps its wakeup.
    async fn re_defer<C>(
        &self,
        context: &C,
        key: &Key,
        retry_count: u32,
    ) -> Result<u32, DeferError<S::Error, T::Error>>
    where
        C: EventContext<Payload = T::Payload>,
    {
        let mut pending = RetryMove(Some(context));
        self.schedule_retry_timer(context, retry_count.saturating_add(1))
            .await?;
        let count = self
            .store
            .increment_retry_count(key, retry_count)
            .await
            .map_err(DeferError::Store)?;
        pending.0 = None;
        Ok(count)
    }

    /// A transient error keeps the delivery. A permanent error ends it.
    /// A terminal error leaves the queue to the next owner.
    pub(super) async fn handle_retry_failure<C>(
        &self,
        context: &C,
        deferred_trigger: &Trigger,
        original_time: CompactDateTime,
        retry_count: u32,
        demand: DemandType,
        error: T::Error,
    ) -> Result<TimerDeferOutput<T::Output, T::Error>, DeferError<S::Error, T::Error>>
    where
        C: EventContext<Payload = T::Payload>,
    {
        let error_category = error.classify_error();
        let exception = format!("{error:?}").into_boxed_str();

        let key = &deferred_trigger.key;
        match error_category {
            ErrorCategory::Transient => {
                let count = self.re_defer(context, key, retry_count).await?;
                info!(
                    key = %key,
                    retry_count = count,
                    topic = %self.topic,
                    partition = self.partition,
                    "Prosody defers the failed timer again"
                );
            }
            ErrorCategory::Permanent => {
                error!(
                    key = %key,
                    time = %original_time,
                    retry_count = retry_count,
                    topic = %self.topic,
                    partition = self.partition,
                    "Prosody discards a deferred delivery after a permanent error: {error:#}"
                );
            }
            ErrorCategory::Terminal => {}
        }
        self.sender.emit_timer(
            TimerEventType::Failed {
                demand_type: demand,
                error_category,
                exception,
            },
            key.clone(),
            deferred_trigger.time,
            deferred_trigger.timer_type,
            self.source.clone(),
        );
        if error_category == ErrorCategory::Transient {
            Ok(TimerDeferOutput::Deferred(error))
        } else {
            Err(DeferError::Handler(error))
        }
    }

    /// Stateless test contexts have no session to drive settlement.
    #[cfg(test)]
    async fn commit_mock<C: EventContext>(
        &self,
        context: &C,
        completion: &super::super::FinalTimer,
    ) -> Result<(), DeferError<S::Error, T::Error>> {
        let prepared = self
            .store
            .prepare(&completion.selected, completion.next.clone(), None)
            .await
            .map_err(DeferError::Store)?;
        if !prepared.drains() {
            context
                .clear_and_schedule(completion.retry_time, TimerType::DeferredTimer)
                .await
                .map_err(|error| DeferError::Timer(Box::new(error)))?;
        }
        self.store.finish(prepared).await.map_err(DeferError::Store)
    }

    /// Schedules a `DeferredTimer` timer with backoff based on retry count.
    pub(super) async fn schedule_retry_timer<C>(
        &self,
        context: &C,
        retry_count: u32,
    ) -> Result<(), DeferError<S::Error, T::Error>>
    where
        C: EventContext<Payload = T::Payload>,
    {
        let fire_time = self.next_retry_time(retry_count)?;

        context
            .clear_and_schedule(fire_time, TimerType::DeferredTimer)
            .await
            .map_err(|e| DeferError::Timer(Box::new(e)))?;

        debug!(
            fire_time = %fire_time,
            retry_count = retry_count,
            topic = %self.topic,
            partition = self.partition,
            "Scheduled defer retry timer"
        );

        Ok(())
    }

    /// Returns `now + backoff(retry_count)`; used for scheduling retry timers.
    pub(super) fn next_retry_time(
        &self,
        retry_count: u32,
    ) -> Result<CompactDateTime, CompactDateTimeError> {
        let delay = calculate_backoff(&self.config, retry_count);
        let now = CompactDateTime::now()?;
        now.add_duration(delay)
    }
}

async fn move_retry<C: EventContext>(context: &C, time: CompactDateTime) -> Result<(), C::Error> {
    let mut pending = RetryMove(Some(context));
    context
        .clear_and_schedule(time, TimerType::DeferredTimer)
        .await?;
    pending.0 = None;
    Ok(())
}
