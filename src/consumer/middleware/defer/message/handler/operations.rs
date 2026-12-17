use std::ops::ControlFlow;

use tokio::join;
use tracing::{Instrument, debug, error, info, warn};

use super::{HandlerResult, MessageDeferHandler, MessageDeferOutput, Reload};
use crate::consumer::decode::DecodedRecord;
use crate::consumer::event_context::EventContext;
use crate::consumer::message::{ConsumerMessage, ConsumerRecord};
use crate::consumer::middleware::FallibleHandler;
use crate::consumer::middleware::defer::decider::DeferralDecider;
use crate::consumer::middleware::defer::error::DeferError;
use crate::consumer::middleware::defer::message::store::MessageDeferStore;
use crate::consumer::middleware::handler::HandlerMethod;
use crate::consumer::{DemandType, Keyed};
use crate::error::{ClassifyError, ErrorCategory};
use crate::loader::MessageLoader;
use crate::telemetry::event::TimerEventType;
use crate::timers::{TimerType, Trigger};
use crate::{Key, Offset};

impl<T, M, L, D> MessageDeferHandler<T, M, L, D>
where
    T: FallibleHandler<Payload = L::Payload>,
    M: MessageDeferStore,
    L: MessageLoader + 'static,
    D: DeferralDecider,
{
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
    ) -> HandlerResult<MessageDeferOutput<T::Output, T::Error>, T, M, L>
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
    ) -> HandlerResult<u32, T, M, L>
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
    /// - **Permanent**: Surfaces as `Err(DeferError::Rejected(error, _))`. The
    ///   commit hook removes the message and unblocks the queue. The inner sees
    ///   its chosen apply hook with `Err(error)`.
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
    ) -> HandlerResult<MessageDeferOutput<T::Output, T::Error>, T, M, L>
    where
        C: EventContext<Payload = T::Payload>,
    {
        let error_category = error.classify_error();
        let exception = format!("{error:?}").into_boxed_str();

        match error_category {
            ErrorCategory::Transient => {
                // Always re-defer: message is committed to queue, dropping would
                // violate ordering for messages queued behind it. The inner
                // ran and returned `error`; we capture it in `Deferred` so
                // the inner sees `after_abort(Err(error))` (its attempt is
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
                // Only this layer knows the discarded message and its offset.
                // A crash before the removal runs the message again, so this
                // log can repeat.
                error!(
                    key = %message_key,
                    offset = offset,
                    retry_count = retry_count,
                    topic = %self.topic,
                    partition = self.partition,
                    "Prosody discards a deferred message: {error:#}. The error is permanent, so \
                     Prosody removes the message from the deferral queue after the timer commits."
                );

                let completed = self.cover(context, message_key, offset).await?;

                self.sender.message_failed(
                    message_key.clone(),
                    offset,
                    demand,
                    self.source.clone(),
                    error_category,
                    exception,
                );

                Err(DeferError::Rejected(error, completed))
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

    /// Loads the deferred message at `offset`. Breaks with the output of a
    /// dispatch whose inner handler does not run: `Skipped` for a permanent
    /// load error or a key mismatch, and `NoInner` for a transient load
    /// error, which schedules a retry. Returns `Err` only for terminal loader
    /// errors and for failed defer-layer writes.
    pub(super) async fn load_deferred_message<C>(
        &self,
        context: &C,
        message_key: &Key,
        offset: Offset,
        retry_count: u32,
    ) -> HandlerResult<
        ControlFlow<MessageDeferOutput<T::Output, T::Error>, ConsumerRecord<T::Payload>>,
        T,
        M,
        L,
    >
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
                    .await
                    .map(ControlFlow::Break);
            }
        };

        // This skip loses the deferred message, and no other layer logs it.
        // A crash before the removal meets the message again, so this log
        // can repeat.
        if message.key() != message_key {
            error!(
                expected_key = %message_key,
                actual_key = %message.key(),
                offset = offset,
                topic = %self.topic,
                partition = self.partition,
                "Prosody lost a deferred message. Offset {offset} holds a message with a \
                 different key, so Prosody skips it and removes it from the deferral queue after \
                 the timer commits. Check whether someone recreated or compacted the topic."
            );

            let completed = self.cover(context, message_key, offset).await?;
            return Ok(ControlFlow::Break(MessageDeferOutput::Skipped(completed)));
        }

        Ok(ControlFlow::Continue(message))
    }

    /// Handles loader errors: permanent skips, transient retries, terminal
    /// propagates. The inner handler does not run on any of these paths, so
    /// both inner apply hooks stay suppressed.
    pub(super) async fn handle_load_failure<C>(
        &self,
        context: &C,
        message_key: &Key,
        offset: Offset,
        retry_count: u32,
        error: L::Error,
    ) -> HandlerResult<MessageDeferOutput<T::Output, T::Error>, T, M, L>
    where
        C: EventContext<Payload = T::Payload>,
    {
        match error.classify_error() {
            // This skip loses the deferred message, and no other layer logs
            // it. A crash before the removal meets the message again, so this
            // log can repeat.
            ErrorCategory::Permanent => {
                error!(
                    key = %message_key,
                    offset = offset,
                    topic = %self.topic,
                    partition = self.partition,
                    "Prosody lost a deferred message. Prosody cannot load offset {offset}: {error:#}. \
                     Prosody removes the message from the deferral queue after the timer commits. \
                     Check the topic retention, because a deferred message must stay in the topic \
                     until its retry."
                );
                let completed = self.cover(context, message_key, offset).await?;
                Ok(MessageDeferOutput::Skipped(completed))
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
                Ok(MessageDeferOutput::NoInner)
            }
            ErrorCategory::Terminal => Err(DeferError::Loader(error)),
        }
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
    ) -> HandlerResult<MessageDeferOutput<T::Output, T::Error>, T, M, L>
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
    /// On inner success: returns [`MessageDeferOutput::Reloaded`]. Its commit
    /// hook removes the message and forwards `after_commit(Ok(..))` to the
    /// inner. On inner Transient failure: the queued message is re-deferred
    /// and the inner sees `after_abort(Err(..))` via
    /// [`MessageDeferOutput::Deferred`]. On Permanent failure: surfaces as
    /// `Err(DeferError::Rejected(..))`. On Terminal failure: surfaces as
    /// `Err(DeferError::Handler(_))`. The inner sees the wrapping
    /// framework's chosen apply hook with that `Err`.
    pub(super) async fn retry_deferred_message<H, C>(
        &self,
        context: C,
        trigger: &Trigger,
        offset: Offset,
        retry_count: u32,
        demand: DemandType,
        message: ConsumerMessage<H::MessagePayload>,
    ) -> HandlerResult<MessageDeferOutput<T::Output, T::Error>, T, M, L>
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
                let completed = self.cover(&context, message_key, offset).await?;
                info!(
                    key = %message_key,
                    offset = offset,
                    retry_count = retry_count,
                    topic = %self.topic,
                    partition = self.partition,
                    "A deferred message succeeded on retry"
                );
                Ok(MessageDeferOutput::Reloaded(Reload::single(
                    output, completed,
                )))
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

    /// Calls the inner handler on a live `message`, or appends it to the
    /// queue of a deferred key. Defers a transient failure when the policy
    /// selects it.
    pub(super) async fn handle<H, C>(
        &self,
        context: C,
        message: ConsumerMessage<H::MessagePayload>,
        demand_type: DemandType,
    ) -> HandlerResult<MessageDeferOutput<T::Output, T::Error>, T, M, L>
    where
        H: HandlerMethod<T>,
        C: EventContext<Payload = T::Payload>,
    {
        // Already deferred: queue after existing messages to preserve order.
        // The inner handler does not run, so return `NoInner`.
        if let Some(retry_count) = self
            .store
            .is_deferred(message.key())
            .await
            .map_err(DeferError::Store)?
        {
            return self
                .append_to_deferred_queue(&context, H::decoded(&message), retry_count)
                .await;
        }

        // Not deferred: call the handler. Defer a transient failure when enabled.
        let record = H::decoded(&message);
        let error = match H::call(&self.handler, context.clone(), message, demand_type).await {
            Ok(output) => return Ok(MessageDeferOutput::Inner(output)),
            Err(error) => error,
        };

        if !matches!(error.classify_error(), ErrorCategory::Transient) {
            return Err(DeferError::Handler(error));
        }

        // Gate only the initial deferral. Always defer later transient failures again.
        if !self.config.enabled {
            debug!(
                key = %record.meta().key,
                offset = record.meta().offset,
                topic = %self.topic,
                partition = self.partition,
                "Prosody does not defer the message, because deferral is off"
            );
            return Err(DeferError::Handler(error));
        }

        if !self.decider.should_defer() {
            debug!(
                key = %record.meta().key,
                offset = record.meta().offset,
                topic = %self.topic,
                partition = self.partition,
                "Prosody does not defer the message, because the deferral policy did not select it"
            );
            return Err(DeferError::Handler(error));
        }

        self.defer_message(context, record, error).await
    }
}
