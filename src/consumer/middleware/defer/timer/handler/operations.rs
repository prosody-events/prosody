use std::sync::Arc;

use tracing::{Instrument, debug, error, info};

use super::super::context::TimerDeferContext;
use super::super::replacement::Replacement;
use super::super::store::{TimerDeferStore, TimerRetryCompletionResult};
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
use crate::timers::{TimerType, Trigger};

impl<T, S, D> TimerDeferHandler<T, S, D>
where
    T: FallibleHandler,
    S: TimerDeferStore,
    D: DeferralDecider,
{
    /// Handles an `Application` timer, deferring on transient failure if
    /// enabled.
    ///
    /// Returns:
    /// - [`TimerDeferOutput::NoInner`] when the key was already deferred and
    ///   this trigger is appended to its queue (inner not invoked).
    /// - [`TimerDeferOutput::Inner`] when the inner handler ran and produced an
    ///   output.
    /// - [`TimerDeferOutput::Deferred`] when the inner ran, returned a
    ///   transient error, and the middleware enqueued a retry. The wrapped
    ///   inner error must be threaded into `after_abort` on the inner.
    /// - `Err(DeferError::Handler(e))` when the inner ran and the error must
    ///   surface (non-transient, or transient but deferral disabled).
    pub(super) async fn handle_application_timer<C>(
        &self,
        context: C,
        trigger: Trigger,
        demand_type: DemandType,
    ) -> Result<TimerDeferOutput<T::Output, T::Error>, DeferError<S::Error, T::Error>>
    where
        C: EventContext<Payload = T::Payload>,
    {
        // Check if key is already deferred - queue behind existing entry
        if let Some(retry_count) = self
            .store
            .is_deferred(&trigger.key)
            .await
            .map_err(DeferError::Store)?
        {
            return self
                .append_to_deferred_queue(&context, &trigger, retry_count)
                .await;
        }

        // Try handler, defer on transient failure if enabled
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

        // Check deferral eligibility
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

        debug!(
            key = %key,
            scheduled_time = %trigger.time,
            topic = %self.topic,
            partition = self.partition,
            "The retry timer of a deferred timer fired"
        );

        // Get next deferred timer
        let Some((stored_trigger, retry_count)) = self
            .store
            .get_next_deferred_timer(key)
            .await
            .map_err(DeferError::Store)?
        else {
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
        let replacement = Arc::new(Replacement::new(stored_trigger.time));
        let context = TimerDeferContext::reloading(
            context,
            self.store.clone(),
            key.clone(),
            replacement.clone(),
        );
        if let Ok(marker) = context.marker_identity() {
            let timer = &stored_trigger;
            let event = TimerEventRef::new(timer.timer_type, timer.time, timer.tag);
            marker.set_reload(Reload::Timer(event));
        }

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

        self.sender.timer_succeeded(
            trigger.key.clone(),
            trigger.time,
            trigger.timer_type,
            demand,
            self.source.clone(),
        );

        self.schedule_retry_timer(&context, 0).await?;

        info!(
            key = %key,
            original_time = %stored_trigger.time,
            retry_count = retry_count,
            topic = %self.topic,
            partition = self.partition,
            "A deferred timer succeeded on retry"
        );

        let completion = Completion::new(key.clone(), replacement);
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

    /// Handles retry failures by error category.
    ///
    /// `deferred_trigger` is the `DeferredTimer` that fired (used for
    /// telemetry). `stored_trigger` is the original `Application` timer
    /// retrieved from the store (used for store operations).
    ///
    /// On a transient error this returns [`TimerDeferOutput::Deferred`]
    /// carrying the inner error so the apply hooks route to
    /// `after_abort(Err(inner_err))` on the inner — the inner's retry attempt
    /// is being rolled back and another `DeferredTimer` will re-dispatch it.
    /// Permanent and terminal errors propagate as `Err(DeferError::Handler)`.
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

        match error_category {
            ErrorCategory::Transient => {
                // Always re-defer: timer is committed to queue
                let new_retry_count = self
                    .re_defer(context, &deferred_trigger.key, retry_count)
                    .await?;

                self.sender.emit_timer(
                    TimerEventType::Failed {
                        demand_type: demand,
                        error_category,
                        exception,
                    },
                    deferred_trigger.key.clone(),
                    deferred_trigger.time,
                    deferred_trigger.timer_type,
                    self.source.clone(),
                );

                info!(
                    key = %deferred_trigger.key,
                    time = %deferred_trigger.time,
                    retry_count = new_retry_count,
                    topic = %self.topic,
                    partition = self.partition,
                    "A deferred timer failed again with a transient error, so Prosody defers it again"
                );

                Ok(TimerDeferOutput::Deferred(error))
            }
            ErrorCategory::Permanent => {
                // Only this layer knows the lost timer and its original time.
                error!(
                    key = %deferred_trigger.key,
                    time = %deferred_trigger.time,
                    retry_count = retry_count,
                    topic = %self.topic,
                    partition = self.partition,
                    "Prosody lost a deferred timer: {error:#}. The error is permanent, so \
                     Prosody removes the timer from the deferral queue."
                );

                self.complete_and_advance(context, stored_trigger).await?;

                self.sender.emit_timer(
                    TimerEventType::Failed {
                        demand_type: demand,
                        error_category,
                        exception,
                    },
                    deferred_trigger.key.clone(),
                    deferred_trigger.time,
                    deferred_trigger.timer_type,
                    self.source.clone(),
                );

                Err(DeferError::Handler(error))
            }
            ErrorCategory::Terminal => {
                self.sender.emit_timer(
                    TimerEventType::Failed {
                        demand_type: demand,
                        error_category,
                        exception,
                    },
                    deferred_trigger.key.clone(),
                    deferred_trigger.time,
                    deferred_trigger.timer_type,
                    self.source.clone(),
                );

                Err(DeferError::Handler(error))
            }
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
        self.dequeue(context, &trigger.key, trigger.time).await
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
    ) -> Result<(), DeferError<S::Error, T::Error>>
    where
        C: EventContext<Payload = T::Payload>,
    {
        let result = self
            .store
            .complete_retry_success(key, time)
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
