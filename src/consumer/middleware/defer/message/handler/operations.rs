use tokio::join;
use tracing::{Instrument, debug, error, info, warn};

use super::{Completion, MessageDeferHandler, MessageDeferOutput};
use crate::consumer::decode::DecodedRecord;
use crate::consumer::event_context::EventContext;
use crate::consumer::message::{ConsumerMessage, ConsumerRecord};
use crate::consumer::middleware::FallibleHandler;
use crate::consumer::middleware::defer::calculate_backoff;
use crate::consumer::middleware::defer::decider::DeferralDecider;
use crate::consumer::middleware::defer::error::{DeferError, DeferResult};
use crate::consumer::middleware::defer::message::store::{
    MessageDeferStore, MessageRetryCompletionResult,
};
use crate::consumer::middleware::handler::HandlerMethod;
use crate::consumer::{DemandType, Keyed};
use crate::error::{ClassifyError, ErrorCategory};
use crate::loader::MessageLoader;
use crate::telemetry::event::TimerEventType;
use crate::timers::datetime::CompactDateTime;
use crate::timers::{TimerType, Trigger};
use crate::{Key, Offset};

impl<T, M, L, D> MessageDeferHandler<T, M, L, D>
where
    T: FallibleHandler<Payload = L::Payload>,
    M: MessageDeferStore,
    L: MessageLoader + 'static,
    D: DeferralDecider,
{
    /// Returns `now + backoff(retry_count)`; used for scheduling timers.
    pub(super) fn next_retry_time(
        &self,
        retry_count: u32,
    ) -> DeferResult<CompactDateTime, M::Error, T::Error, L::Error> {
        let delay = calculate_backoff(&self.config, retry_count);
        let now = CompactDateTime::now()?;
        Ok(now.add_duration(delay)?)
    }

    /// Schedules a `DeferredMessage` timer with backoff based on retry count.
    pub(super) async fn schedule_retry_timer<C>(
        &self,
        context: &C,
        retry_count: u32,
    ) -> DeferResult<(), M::Error, T::Error, L::Error>
    where
        C: EventContext<Payload = T::Payload>,
    {
        let fire_time = self.next_retry_time(retry_count)?;

        context
            .clear_and_schedule(fire_time, TimerType::DeferredMessage)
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

    /// Removes the message from the queue after a permanent failure or a
    /// corrupted entry. The timer write covers the next message before the
    /// queue advances.
    pub(super) async fn complete_and_advance<C>(
        &self,
        context: &C,
        message_key: &Key,
        offset: Offset,
    ) -> DeferResult<(), M::Error, T::Error, L::Error>
    where
        C: EventContext<Payload = T::Payload>,
    {
        self.schedule_retry_timer(context, 0).await?;
        self.dequeue(context, message_key, offset).await
    }

    /// Removes the message at `offset` from the queue of `message_key`. A
    /// covering retry timer exists already. An empty queue clears the timer,
    /// so a drained queue pays one timer insert and one clear. A stray retry
    /// timer on an empty queue reloads nothing. The fire consumes it, and the
    /// handler deletes the key.
    pub(super) async fn dequeue<C>(
        &self,
        context: &C,
        message_key: &Key,
        offset: Offset,
    ) -> DeferResult<(), M::Error, T::Error, L::Error>
    where
        C: EventContext<Payload = T::Payload>,
    {
        let result = self
            .store
            .complete_retry_success(message_key, offset)
            .await
            .map_err(DeferError::Store)?;

        if matches!(result, MessageRetryCompletionResult::Completed) {
            context
                .clear_scheduled(TimerType::DeferredMessage)
                .await
                .map_err(|e| DeferError::Timer(Box::new(e)))?;
        }

        Ok(())
    }

    /// Appends to an already-deferred key's queue. A key without a retry
    /// timer receives one before the append. A key that receives no traffic
    /// keeps its queue until the rows expire. The scheduled read is one cached
    /// lookup beside the durable append; the short `Vec` it returns is the
    /// cost of the heal. The inner handler does not run and
    /// [`MessageDeferOutput::NoInner`] suppresses both apply hooks.
    pub(super) async fn append_to_deferred_queue<C>(
        &self,
        context: &C,
        record: DecodedRecord<T::Payload>,
        retry_count: u32,
    ) -> DeferResult<MessageDeferOutput<T::Output, T::Error>, M::Error, T::Error, L::Error>
    where
        C: EventContext<Payload = T::Payload>,
    {
        let meta = record.meta();
        let (message_key, offset) = (meta.key.clone(), meta.offset);
        let scheduled = context
            .scheduled(TimerType::DeferredMessage)
            .await
            .map_err(|e| DeferError::Timer(Box::new(e)))?;

        if scheduled.is_empty() {
            self.schedule_retry_timer(context, retry_count).await?;
            info!(
                key = %message_key,
                offset = offset,
                retry_count = retry_count,
                topic = %self.topic,
                partition = self.partition,
                "Prosody scheduled a missing retry timer for a deferred key"
            );
        }

        let (appended, ()) = join!(
            self.store.defer_additional_message(&message_key, offset),
            self.loader.cache_record(record),
        );
        appended.map_err(DeferError::Store)?;

        debug!(
            key = %message_key,
            offset = offset,
            topic = %self.topic,
            partition = self.partition,
            "Prosody deferred the message, because its key already has deferred messages"
        );

        Ok(MessageDeferOutput::NoInner)
    }

    /// Schedules the next retry, then records the attempt.
    /// Timer first, then store: the timer still fires on a partial failure.
    async fn re_defer<C>(
        &self,
        context: &C,
        key: &Key,
        retry_count: u32,
    ) -> DeferResult<u32, M::Error, T::Error, L::Error>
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

    /// Handles retry failures by error category:
    /// - **Transient**: Always re-defer (maintains completion invariant).
    ///   Returns [`MessageDeferOutput::Deferred`] carrying the inner error so
    ///   that `after_abort(Err(e))` is forwarded to the inner — the same
    ///   logical message will be re-dispatched when the rescheduled timer
    ///   fires.
    /// - **Permanent**: Remove and advance (unblocks queue). Surfaces as
    ///   `Err(DeferError::Handler(error))`; the inner sees its chosen apply
    ///   hook with `Err(error)` (final — the message will not be retried).
    /// - **Terminal**: Propagate without state change (shutdown handling).
    ///   Surfaces as `Err(DeferError::Handler(error))`.
    pub(super) async fn handle_retry_failure<C>(
        &self,
        context: &C,
        message_key: &Key,
        offset: Offset,
        retry_count: u32,
        demand: DemandType,
        error: T::Error,
    ) -> DeferResult<MessageDeferOutput<T::Output, T::Error>, M::Error, T::Error, L::Error>
    where
        C: EventContext<Payload = T::Payload>,
    {
        let error_category = error.classify_error();
        let exception = format!("{error:?}").into_boxed_str();

        match error_category {
            ErrorCategory::Transient => {
                // Always re-defer: message is committed to queue, dropping
                // would violate ordering for messages queued behind it. The
                // inner ran and returned `error`; we capture it in `Deferred`
                // so the inner sees `after_abort(Err(error))` (its attempt is
                // being rolled back; a retry is coming via the rescheduled
                // timer).
                let new_retry_count = self.re_defer(context, message_key, retry_count).await?;

                self.sender.message_failed(
                    message_key.clone(),
                    offset,
                    demand,
                    self.source.clone(),
                    error_category,
                    exception,
                );

                info!(
                    key = %message_key,
                    offset = offset,
                    retry_count = new_retry_count,
                    topic = %self.topic,
                    partition = self.partition,
                    "A deferred message failed again with a transient error, so Prosody defers it again"
                );

                Ok(MessageDeferOutput::Deferred(error))
            }
            ErrorCategory::Permanent => {
                // Only this layer knows the lost message and its offset.
                error!(
                    key = %message_key,
                    offset = offset,
                    retry_count = retry_count,
                    topic = %self.topic,
                    partition = self.partition,
                    "Prosody lost a deferred message: {error:#}. The error is permanent, so \
                     Prosody removes the message from the deferral queue."
                );

                self.complete_and_advance(context, message_key, offset)
                    .await?;

                self.sender.message_failed(
                    message_key.clone(),
                    offset,
                    demand,
                    self.source.clone(),
                    error_category,
                    exception,
                );

                Err(DeferError::Handler(error))
            }
            ErrorCategory::Terminal => {
                self.sender.message_failed(
                    message_key.clone(),
                    offset,
                    demand,
                    self.source.clone(),
                    error_category,
                    exception,
                );

                Err(DeferError::Handler(error))
            }
        }
    }

    /// Loads message from Kafka. Returns `None` if the load failed and was
    /// handled at the defer layer (timer rescheduled, queue advanced past a
    /// permanently broken offset, or key-mismatch skip) — the inner handler
    /// is *not* invoked for this dispatch and the caller surfaces
    /// [`MessageDeferOutput::NoInner`]. Returns `Err` only for terminal
    /// loader errors.
    pub(super) async fn load_deferred_message<C>(
        &self,
        context: &C,
        message_key: &Key,
        offset: Offset,
        retry_count: u32,
    ) -> DeferResult<Option<ConsumerRecord<T::Payload>>, M::Error, T::Error, L::Error>
    where
        C: EventContext<Payload = T::Payload>,
    {
        let message = match self
            .loader
            .load_message(self.topic, self.partition, offset)
            .await
        {
            Ok(msg) => msg,
            Err(error) => {
                return self
                    .handle_load_failure(context, message_key, offset, retry_count, error)
                    .await;
            }
        };

        // This skip loses the deferred message, and no other layer logs it.
        if message.key() != message_key {
            error!(
                expected_key = %message_key,
                actual_key = %message.key(),
                offset = offset,
                topic = %self.topic,
                partition = self.partition,
                "Prosody lost a deferred message. Offset {offset} holds a message with a \
                 different key, so Prosody skips it. Check whether someone recreated or \
                 compacted the topic."
            );

            self.complete_and_advance(context, message_key, offset)
                .await?;

            return Ok(None);
        }

        Ok(Some(message))
    }

    /// Handles loader errors: permanent skips, transient retries, terminal
    /// propagates. The inner handler does not run on any of these paths, so
    /// the caller maps the resulting `Ok(None)` / `Err(Loader)` to
    /// [`MessageDeferOutput::NoInner`] / `Err` and both inner apply hooks
    /// stay suppressed.
    pub(super) async fn handle_load_failure<C>(
        &self,
        context: &C,
        message_key: &Key,
        offset: Offset,
        retry_count: u32,
        error: L::Error,
    ) -> DeferResult<Option<ConsumerRecord<T::Payload>>, M::Error, T::Error, L::Error>
    where
        C: EventContext<Payload = T::Payload>,
    {
        match error.classify_error() {
            // This skip loses the deferred message, and no other layer logs it.
            ErrorCategory::Permanent => {
                error!(
                    key = %message_key,
                    offset = offset,
                    topic = %self.topic,
                    partition = self.partition,
                    "Prosody lost a deferred message. Prosody cannot load offset {offset}: {error:#}. \
                     Check the topic retention, because a deferred message must stay in the \
                     topic until its retry."
                );
                self.complete_and_advance(context, message_key, offset)
                    .await?;
            }
            ErrorCategory::Transient => {
                let new_retry_count = self.re_defer(context, message_key, retry_count).await?;

                warn!(
                    key = %message_key,
                    offset = offset,
                    retry_count = new_retry_count,
                    topic = %self.topic,
                    partition = self.partition,
                    "Prosody cannot load a deferred message: {error:#}. Prosody retries it later."
                );
            }
            ErrorCategory::Terminal => {
                return Err(DeferError::Loader(error));
            }
        }
        Ok(None)
    }

    /// Defers a message for the first time.
    ///
    /// `inner_error` is the transient error returned by the inner handler
    /// for *this* dispatch — it is preserved in the returned
    /// [`MessageDeferOutput::Deferred`] so the inner sees
    /// `after_abort(Err(inner_error))` (its attempt is being rolled back;
    /// the deferred timer will re-dispatch the same logical message).
    pub(super) async fn defer_message<C>(
        &self,
        context: C,
        record: DecodedRecord<T::Payload>,
        inner_error: T::Error,
    ) -> DeferResult<MessageDeferOutput<T::Output, T::Error>, M::Error, T::Error, L::Error>
    where
        C: EventContext<Payload = T::Payload>,
    {
        let meta = record.meta();
        let (key, offset) = (meta.key.clone(), meta.offset);
        join!(
            self.schedule_retry_timer(&context, 0),
            self.loader.cache_record(record),
        )
        .0?;

        self.store
            .defer_first_message(&key, offset)
            .await
            .map_err(DeferError::Store)?;

        info!(
            key = %key,
            offset = offset,
            topic = %self.topic,
            partition = self.partition,
            "Prosody deferred the message and retries it later"
        );

        Ok(MessageDeferOutput::Deferred(inner_error))
    }

    /// Retries a deferred message and emits timer + message telemetry.
    ///
    /// On inner success: covers the queue with a retry timer and returns
    /// [`MessageDeferOutput::Reloaded`]. The message stays in the queue
    /// until `after_commit` spends the [`Completion`]. On inner Transient
    /// failure: the queued message is re-deferred and the inner sees
    /// `after_abort(Err(..))` via [`MessageDeferOutput::Deferred`]. On
    /// Permanent / Terminal failure: surfaces as
    /// `Err(DeferError::Handler(_))` and the inner sees the wrapping
    /// framework's chosen apply hook with that `Err`.
    pub(super) async fn retry_deferred_message<H, C>(
        &self,
        context: C,
        trigger: &Trigger,
        offset: Offset,
        retry_count: u32,
        demand: DemandType,
        message: ConsumerMessage<H::MessagePayload>,
    ) -> DeferResult<MessageDeferOutput<T::Output, T::Error>, M::Error, T::Error, L::Error>
    where
        C: EventContext<Payload = T::Payload>,
        H: HandlerMethod<T>,
    {
        let message_key = &trigger.key;

        self.sender.timer_dispatched(
            trigger.key.clone(),
            trigger.time,
            trigger.timer_type,
            demand,
            self.source.clone(),
        );

        self.sender
            .message_dispatched(message_key.clone(), offset, demand, self.source.clone());

        // Instrument with the reload span so the retried handler runs inside
        // it ambiently, mirroring the partition dispatch arms.
        let load_span = message.span();
        match H::call(&self.handler, context.clone(), message, demand)
            .instrument(load_span)
            .await
        {
            Ok(output) => {
                self.sender.timer_succeeded(
                    trigger.key.clone(),
                    trigger.time,
                    trigger.timer_type,
                    demand,
                    self.source.clone(),
                );
                self.sender.message_succeeded(
                    message_key.clone(),
                    offset,
                    demand,
                    self.source.clone(),
                );
                self.schedule_retry_timer(&context, 0).await?;
                info!(
                    key = %message_key,
                    offset = offset,
                    retry_count = retry_count,
                    topic = %self.topic,
                    partition = self.partition,
                    "A deferred message succeeded on retry"
                );
                let completion = Completion::new(message_key.clone(), offset);
                Ok(MessageDeferOutput::Reloaded(output, completion))
            }
            Err(error) => {
                let error_category = error.classify_error();
                let exception = format!("{error:?}").into_boxed_str();
                self.sender.emit_timer(
                    TimerEventType::Failed {
                        demand_type: demand,
                        error_category,
                        exception,
                    },
                    trigger.key.clone(),
                    trigger.time,
                    trigger.timer_type,
                    self.source.clone(),
                );
                self.handle_retry_failure(&context, message_key, offset, retry_count, demand, error)
                    .await
            }
        }
    }
}
