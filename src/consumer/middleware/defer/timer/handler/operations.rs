use std::sync::Arc;

use tracing::{Instrument, debug, error, info};

use super::super::context::TimerDeferContext;
use super::super::replacement::{Replacement, ReplacementError, resolve_other, stop};
use super::super::store::{Successor, TimerDeferStore, TimerRetryCompletionResult};
use super::{Completion, TimerDeferHandler, TimerDeferOutput};
use crate::Key;
use crate::consumer::DemandType;
use crate::consumer::event_context::EventContext;
use crate::consumer::middleware::FallibleHandler;
use crate::consumer::middleware::defer::calculate_backoff;
use crate::consumer::middleware::defer::decider::DeferralDecider;
use crate::consumer::middleware::defer::error::DeferError;
use crate::error::{ClassifyError, ErrorCategory};
use crate::state::TimerEventRef;
use crate::state::session::{MarkerAccessExt, Reload};
use crate::telemetry::event::TimerEventType;
use crate::timers::datetime::{CompactDateTime, CompactDateTimeError};
use crate::timers::duration::CompactDuration;
use crate::timers::{TimerType, Trigger};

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
        if let Some((_, retry_count, _, pending)) = self
            .store
            .read_head(&trigger.key)
            .await
            .map_err(DeferError::Store)?
            && let Some(retry_count) =
                resolve_other(&context, &self.store, &trigger.key, retry_count, pending)
                    .await
                    .map_err(|e| DeferError::Timer(Box::new(e)))?
        {
            return self
                .append_to_deferred_queue(&context, &trigger, retry_count)
                .await;
        }

        let error = match self
            .handler
            .on_timer(context.clone(), trigger.clone(), demand_type)
            .await
        {
            Ok(output) => return Ok(TimerDeferOutput::Inner(output)),
            Err(error) => error,
        };

        if !matches!(error.classify_error(), ErrorCategory::Transient) {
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

    /// The retry covers the head until the next successful completion.
    async fn load<C: EventContext>(
        &self,
        context: &C,
        key: &Key,
    ) -> Result<Option<(Trigger, u32, Successor)>, DeferError<S::Error, T::Error>> {
        let head = self.store.read_head(key).await.map_err(|error| {
            if error.classify_error() == ErrorCategory::Transient {
                return DeferError::Store(error);
            }
            stop(context);
            DeferError::Timer(Box::new(ReplacementError::Store(error)))
        })?;
        let Some((stored_trigger, retry_count, next, pending)) = head else {
            // Queue empty - clear orphaned timer. Inner did not run, so the
            // inner has no apply work for this dispatch.
            debug!(
                key = %key,
                topic = %self.topic,
                partition = self.partition,
                "Prosody deletes a retry timer that has no deferred timer"
            );

            self.store
                .delete_key(key)
                .await
                .map_err(DeferError::Store)?;

            return Ok(None);
        };

        let retry_count = if next.pending() {
            retry_count
        } else {
            resolve_other(context, &self.store, key, retry_count, pending)
                .await
                .map_err(|e| DeferError::Timer(Box::new(e)))?
                .unwrap_or_default()
        };

        Ok(Some((stored_trigger, retry_count, next)))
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

        let Some((stored_trigger, retry_count, next)) = self.load(&context, key).await? else {
            return Ok(TimerDeferOutput::NoInner);
        };

        debug!(
            key = %key,
            original_time = %stored_trigger.time,
            retry_count = retry_count,
            topic = %self.topic,
            partition = self.partition,
            "Prosody loaded a deferred timer and retries it"
        );

        // The retry runs the stored timer, so its sends derive from that timer,
        // as on its first fire. See `MarkerIdentity::send_source`.
        let marker = context.marker_identity();
        let timer = &stored_trigger;
        let ttl = marker.as_ref().map_or(CompactDuration::MIN, |marker| {
            let event = TimerEventRef::new(timer.timer_type, timer.time, timer.tag);
            marker.set_reload(Reload::Timer(event));
            marker.dedup_ttl()
        });
        let replacement = Arc::new(Replacement::new(timer.time, timer.tag, ttl, next));
        let context = TimerDeferContext::reloading(
            context,
            self.store.clone(),
            key.clone(),
            replacement.clone(),
        );
        let restore = async || {
            replacement
                .restore(&context, &self.store, key)
                .await
                .map_err(|e| DeferError::Timer(Box::new(e)))
        };

        let demand = demand.retried(retry_count.saturating_add(1));

        // Emit dispatched for the DeferredTimer that actually fired.
        self.sender.timer_dispatched(
            trigger.key.clone(),
            trigger.time,
            trigger.timer_type,
            demand,
            self.source.clone(),
        );

        // Instrument with the reload span so the retried handler runs inside
        // it ambiently, mirroring the partition dispatch arms.
        let output = match self
            .handler
            .on_timer(context.clone(), stored_trigger.clone(), demand)
            .instrument(stored_trigger.span())
            .await
        {
            Ok(output) => output,
            Err(error) => {
                restore().await?;
                return self
                    .handle_retry_failure(
                        &context,
                        &trigger,
                        &stored_trigger,
                        retry_count,
                        demand,
                        error,
                    )
                    .await;
            }
        };

        if marker.is_ok_and(|marker| marker.rejected()) {
            restore().await?;
        }

        self.sender.timer_succeeded(
            trigger.key.clone(),
            trigger.time,
            trigger.timer_type,
            demand,
            self.source.clone(),
        );

        if let Err(error) = self.schedule_retry_timer(&context, 0).await {
            restore().await?;
            return Err(error);
        }

        info!(
            key = %key,
            original_time = %stored_trigger.time,
            retry_count = retry_count,
            topic = %self.topic,
            partition = self.partition,
            "A deferred timer succeeded on retry"
        );

        let completion = Completion::new(&stored_trigger);
        Ok(TimerDeferOutput::Reloaded(output, completion))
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

    /// Appends to an already-deferred key's queue. A key without a retry
    /// timer receives one before the append. A key that receives no traffic
    /// keeps its queue until the rows expire. The scheduled read is one cached
    /// lookup beside the durable append; the short `Vec` it returns is the
    /// cost of the heal. The inner handler does not run and
    /// [`TimerDeferOutput::NoInner`] suppresses both apply hooks.
    pub(super) async fn append_to_deferred_queue<C>(
        &self,
        context: &C,
        trigger: &Trigger,
        retry_count: u32,
    ) -> Result<TimerDeferOutput<T::Output, T::Error>, DeferError<S::Error, T::Error>>
    where
        C: EventContext<Payload = T::Payload>,
    {
        let scheduled = context
            .scheduled(TimerType::DeferredTimer)
            .await
            .map_err(|e| DeferError::Timer(Box::new(e)))?;

        if scheduled.is_empty() {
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

    /// Schedules the next retry, then records the attempt.
    /// Timer first, then store: the timer still fires on a partial failure.
    async fn re_defer<C>(
        &self,
        context: &C,
        key: &Key,
        retry_count: u32,
    ) -> Result<u32, DeferError<S::Error, T::Error>>
    where
        C: EventContext<Payload = T::Payload>,
    {
        self.schedule_retry_timer(context, retry_count.saturating_add(1))
            .await?;
        self.store
            .increment_retry_count(key, retry_count)
            .await
            .map_err(DeferError::Store)
    }

    /// A transient error keeps the delivery. A permanent error ends it.
    /// A terminal error leaves the queue to the next owner.
    pub(super) async fn handle_retry_failure<C>(
        &self,
        context: &C,
        deferred_trigger: &Trigger,
        stored_trigger: &Trigger,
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
                    time = %stored_trigger.time,
                    retry_count = retry_count,
                    topic = %self.topic,
                    partition = self.partition,
                    "Prosody discards a deferred delivery after a permanent error: {error:#}"
                );
                self.complete_and_advance(context, stored_trigger).await?;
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

    /// Removes the timer from the queue after a permanent failure or a
    /// corrupted entry. The timer write covers the next entry before the
    /// queue advances.
    pub(super) async fn complete_and_advance<C>(
        &self,
        context: &C,
        trigger: &Trigger,
    ) -> Result<(), DeferError<S::Error, T::Error>>
    where
        C: EventContext<Payload = T::Payload>,
    {
        self.schedule_retry_timer(context, 0).await?;
        self.dequeue(context, &trigger.key, trigger.time, trigger.tag)
            .await
    }

    /// Removes the timer at `time` from the queue of `key`. A covering retry
    /// timer exists already. An empty queue clears the timer, so a drained
    /// queue pays one timer insert and one clear. A stray retry timer on an
    /// empty queue reloads nothing. The fire consumes it, and the handler
    /// deletes the key.
    pub(super) async fn dequeue<C>(
        &self,
        context: &C,
        key: &Key,
        time: CompactDateTime,
        tag: i32,
    ) -> Result<(), DeferError<S::Error, T::Error>>
    where
        C: EventContext<Payload = T::Payload>,
    {
        let result = self
            .store
            .complete_retry_success(key, time, tag)
            .await
            .map_err(DeferError::Store)?;

        if matches!(result, TimerRetryCompletionResult::Completed) {
            context
                .clear_scheduled(TimerType::DeferredTimer)
                .await
                .map_err(|e| DeferError::Timer(Box::new(e)))?;
        }

        Ok(())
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
