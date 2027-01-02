use tokio::join;
use tracing::{Instrument, debug, error, info, warn};

use super::{Completion, MessageDeferHandler, MessageDeferOutput};
use crate::consumer::decode::DecodedRecord;
use crate::consumer::event_context::EventContext;
use crate::consumer::message::ConsumerRecord;
use crate::consumer::middleware::defer::decider::DeferralDecider;
use crate::consumer::middleware::defer::error::{DeferError, DeferResult};
use crate::consumer::middleware::defer::message::store::{
    MessageDeferStore, MessageRetryCompletionResult,
};
use crate::consumer::middleware::defer::{Covered, calculate_backoff};
use crate::consumer::middleware::{FallibleHandler, recovery_owns};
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
    ) -> DeferResult<Covered, M::Error, T::Error, L::Error>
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

        Ok(Covered(()))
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
        let covered = self.schedule_retry_timer(context, 0).await?;
        let completion = Completion::new(covered, message_key.clone(), offset);
        self.dequeue(context, &completion).await
    }

    /// Removes a finished message from the queue. An empty queue clears its
    /// retry timer, so a drained queue pays one timer insert and one clear. A
    /// stray retry timer on an empty queue reloads nothing. The fire consumes
    /// it, and the handler deletes the key.
    ///
    /// After a store error, the message can still be in the queue, so the
    /// retry timer moves to a backoff. The delay does not grow while the
    /// removal keeps failing, because the same store holds the retry count.
    pub(super) async fn dequeue<C>(
        &self,
        context: &C,
        Completion { key, last, retry }: &Completion,
    ) -> DeferResult<(), M::Error, T::Error, L::Error>
    where
        C: EventContext<Payload = T::Payload>,
    {
        let result = match self.store.complete_through(key, *last, *retry).await {
            Ok(result) => result,
            Err(error) => {
                self.schedule_retry_timer(context, 1).await?;
                return Err(DeferError::Store(error));
            }
        };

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
    pub(super) async fn re_defer<C>(
        &self,
        context: &C,
        key: &Key,
        retry_count: u32,
    ) -> DeferResult<(Covered, u32), M::Error, T::Error, L::Error>
    where
        C: EventContext<Payload = T::Payload>,
    {
        let covered = self
            .schedule_retry_timer(context, retry_count.saturating_add(1))
            .await?;
        let count = self
            .store
            .increment_retry_count(key, retry_count)
            .await
            .map_err(DeferError::Store)?;
        Ok((covered, count))
    }

    /// Defer a transient failure again. Remove the message on a permanent
    /// failure. Leave the queue intact on shutdown or transfer to recovery.
    async fn handle_retry_failure<C>(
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
        // The checkpoint excludes the current message. Preserve its queue
        // entry.
        if recovery_owns(context) {
            return Err(DeferError::Handler(error));
        }
        let error_category = error.classify_error();
        self.sender.message_failed(
            message_key.clone(),
            offset,
            demand,
            self.source.clone(),
            error_category,
            format!("{error:?}").into_boxed_str(),
        );
        match error_category {
            ErrorCategory::Transient => {
                let (_, count) = self.re_defer(context, message_key, retry_count).await?;
                info!(key = %message_key, offset, retry_count = count, topic = %self.topic,
                    partition = self.partition, "Prosody deferred the message again");
                Ok(MessageDeferOutput::Deferred(error))
            }
            ErrorCategory::Permanent => {
                error!(key = %message_key, offset, retry_count, topic = %self.topic,
                    partition = self.partition, "Prosody lost a deferred message. {error:#}");
                self.complete_and_advance(context, message_key, offset)
                    .await?;
                Err(DeferError::Handler(error))
            }
            ErrorCategory::Terminal => Err(DeferError::Handler(error)),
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
                let (_, new_retry_count) = self.re_defer(context, message_key, retry_count).await?;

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

    /// Retry a deferred message. On success, keep the message in the queue
    /// until `after_commit` consumes its [`Completion`]. A timer covers the
    /// queue until then. See [`Self::handle_retry_failure`] for failure cases.
    pub(super) async fn retry_deferred_message<C>(
        &self,
        context: C,
        trigger: &Trigger,
        retry_count: u32,
        demand: DemandType,
        record: ConsumerRecord<T::Payload>,
    ) -> DeferResult<MessageDeferOutput<T::Output, T::Error>, M::Error, T::Error, L::Error>
    where
        C: EventContext<Payload = T::Payload>,
    {
        let key = &trigger.key;
        let offset = record.offset();
        let emit = |event| {
            self.sender.emit_timer(
                event,
                key.clone(),
                trigger.time,
                trigger.timer_type,
                self.source.clone(),
            );
        };
        emit(TimerEventType::Dispatched {
            demand_type: demand,
        });
        self.sender
            .message_dispatched(key.clone(), offset, demand, self.source.clone());

        let span = record.span();
        let _guard = match &record {
            ConsumerRecord::Message(message) => message.process_scope(),
            ConsumerRecord::Excise(message) => message.process_scope(),
        };
        let result = match record {
            ConsumerRecord::Message(message) => {
                self.handler
                    .on_message(context.clone(), message, demand)
                    .instrument(span)
                    .await
            }
            ConsumerRecord::Excise(message) => {
                self.handler
                    .on_excise(context.clone(), message, demand)
                    .instrument(span)
                    .await
            }
        };
        match result {
            Ok(output) => {
                emit(TimerEventType::Succeeded {
                    demand_type: demand,
                });
                self.sender
                    .message_succeeded(key.clone(), offset, demand, self.source.clone());
                let covered = self.schedule_retry_timer(&context, 0).await?;
                info!(%key, offset, retry_count, topic = %self.topic, partition = self.partition,
                    "A deferred message succeeded on retry");
                Ok(MessageDeferOutput::Reloaded(
                    output,
                    Completion::new(covered, key.clone(), offset),
                ))
            }
            Err(error) => {
                emit(TimerEventType::Failed {
                    demand_type: demand,
                    error_category: error.classify_error(),
                    exception: format!("{error:?}").into_boxed_str(),
                });
                self.handle_retry_failure(&context, key, offset, retry_count, demand, error)
                    .await
            }
        }
    }
}
