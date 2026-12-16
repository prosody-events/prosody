use std::ops::ControlFlow;

use tracing::debug;

use super::{Completed, HandlerResult, MessageDeferHandler, MessageDeferOutput};
use crate::consumer::event_context::EventContext;
use crate::consumer::message::{ConsumerMessage, ConsumerRecord};
use crate::consumer::middleware::FallibleHandler;
use crate::consumer::middleware::deduplication::{DedupIdentity, dedup_uuid_for_record};
use crate::consumer::middleware::defer::decider::DeferralDecider;
use crate::consumer::middleware::defer::error::DeferError;
use crate::consumer::middleware::defer::message::store::MessageDeferStore;
use crate::consumer::middleware::handler::{HandlerMethod, OnExcise, OnMessage};
use crate::consumer::middleware::run::{RunHandler, RunOutcome, RunRecords, SplitCause};
use crate::consumer::{DemandType, Keyed};
use crate::error::{ClassifyError, ErrorCategory, RetryAlert};
use crate::loader::MessageLoader;
use crate::state::session::{MarkerAccessExt, MessageMarker, Reload};
use crate::timers::{TimerType, Trigger};

impl<T, M, L, D> MessageDeferHandler<T, M, L, D>
where
    T: FallibleHandler<Payload = L::Payload>,
    M: MessageDeferStore,
    L: MessageLoader + 'static,
    D: DeferralDecider,
    L::Payload: crate::EventIdentity,
{
    async fn handle<H, C>(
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

        // Not deferred: call the handler. Defer a transient failure when
        // enabled.
        let record = H::decoded(&message);
        let error = match H::call(&self.handler, context.clone(), message, demand_type).await {
            Ok(output) => return Ok(MessageDeferOutput::Inner(output)),
            Err(error) => error,
        };

        if !matches!(error.classify_error(), ErrorCategory::Transient) {
            return Err(DeferError::Handler(error));
        }

        // Gate only the initial deferral. Always defer later transient failures
        // again.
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

impl<T, M, L, D> FallibleHandler for MessageDeferHandler<T, M, L, D>
where
    T: FallibleHandler<Payload = L::Payload>,
    M: MessageDeferStore,
    L: MessageLoader + 'static,
    D: DeferralDecider,
    L::Payload: crate::EventIdentity,
{
    type Error = DeferError<M::Error, T::Error, L::Error, Completed>;
    /// Encodes the inner's outcome; drives apply-hook routing. See
    /// [`MessageDeferOutput`] and the module-level apply-hooks section.
    type Output = MessageDeferOutput<T::Output, T::Error>;
    type Payload = T::Payload;

    async fn on_message<C>(
        &self,
        context: C,
        message: ConsumerMessage<T::Payload>,
        demand_type: DemandType,
    ) -> Result<Self::Output, Self::Error>
    where
        C: EventContext<Payload = T::Payload>,
    {
        self.handle::<OnMessage, _>(context, message, demand_type)
            .await
    }

    /// Processes an excise record with the message defer policy.
    async fn on_excise<C>(
        &self,
        context: C,
        message: ConsumerMessage<()>,
        demand_type: DemandType,
    ) -> Result<Self::Output, Self::Error>
    where
        C: EventContext<Payload = Self::Payload>,
    {
        self.handle::<OnExcise, _>(context, message, demand_type)
            .await
    }

    /// Keeps each deferred-message trigger inside this middleware.
    ///
    /// An empty queue returns `NoInner`. It does not enter the application
    /// timer path. This rule preserves the reload identity across attempts.
    async fn on_timer<C>(
        &self,
        context: C,
        trigger: Trigger,
        demand_type: DemandType,
    ) -> Result<Self::Output, Self::Error>
    where
        C: EventContext<Payload = T::Payload>,
    {
        if trigger.timer_type != TimerType::DeferredMessage {
            return self
                .handler
                .on_timer(context, trigger, demand_type)
                .await
                .map(MessageDeferOutput::Inner)
                .map_err(DeferError::Handler);
        }

        let message_key = &trigger.key;

        debug!(
            key = %message_key,
            scheduled_time = %trigger.time,
            topic = %self.topic,
            partition = self.partition,
            "The retry timer of a deferred message fired"
        );

        let Some((offset, retry_count)) = self
            .store
            .get_next_deferred_message(message_key)
            .await
            .map_err(DeferError::Store)?
        else {
            // Orphan timer for an empty queue — inner did not run.
            debug!(
                key = %message_key,
                topic = %self.topic,
                partition = self.partition,
                "Prosody deletes a retry timer that has no deferred message"
            );
            self.store
                .delete_key(message_key)
                .await
                .map_err(DeferError::Store)?;
            return Ok(MessageDeferOutput::NoInner);
        };

        let message = match self
            .load_deferred_message(&context, message_key, offset, retry_count)
            .await?
        {
            ControlFlow::Continue(message) => message,
            // The loader handled the failure: it rescheduled a retry, or it
            // skips a permanent failure or a key mismatch. The inner did not
            // run for this dispatch.
            ControlFlow::Break(output) => return Ok(output),
        };

        // The exactly-one set site of the reload identity override:
        // immediately after the load succeeds and before the inner dispatch,
        // so the dedup filter inside this dispatch and the settle boundary's
        // marker record both read the RELOADED message's id while the
        // session stages under the timer's EventRef. Each load sets it, so a
        // retry re-dispatch of this timer records the head that its final
        // attempt loaded.
        if let Ok(marker) = context.marker_identity() {
            let identity = DedupIdentity {
                version: &self.dedup_version,
                group_id: &self.source,
                topic: self.topic.as_ref(),
                partition: self.partition,
            };
            let dedup_id = dedup_uuid_for_record(identity, &message);
            marker.set_reload(Reload::Message(MessageMarker::new(dedup_id)));
        }

        debug!(
            key = %message_key,
            offset = offset,
            retry_count = retry_count,
            topic = %self.topic,
            partition = self.partition,
            "Prosody loaded a deferred message and retries it"
        );

        let demand = demand_type.retried(retry_count.saturating_add(1));

        match message {
            ConsumerRecord::Message(message) => {
                self.retry_deferred_message::<OnMessage, _>(
                    context,
                    &trigger,
                    offset,
                    retry_count,
                    demand,
                    message,
                )
                .await
            }
            ConsumerRecord::Excise(message) => {
                self.retry_deferred_message::<OnExcise, _>(
                    context,
                    &trigger,
                    offset,
                    retry_count,
                    demand,
                    message,
                )
                .await
            }
        }
    }

    async fn after_commit<C>(&self, context: C, result: Result<Self::Output, Self::Error>)
    where
        C: EventContext<Payload = T::Payload>,
    {
        // Apply-hook routing (see module docs):
        // - Inner(o):       inner ran and succeeded          ->
        //   after_commit(Ok)
        // - Reloaded(o, c): remove the message, then         ->
        //   after_commit(Ok)
        // - Skipped(c):     remove the message, suppress the inner hook
        // - NoInner:        no inner dispatch happened       -> suppress
        // - Deferred(e):    inner ran, transient err deferred ->
        //   after_abort(Err(e)) (retry coming)
        // - Handler(e):     inner ran and surfaced an error  ->
        //   after_commit(Err)
        // - Rejected(e, c): remove the message, then         ->
        //   after_commit(Err)
        // - Store/Timer/Loader: defer-layer rescue failed. Suppress the inner
        //   hook regardless of whether the inner ran on this dispatch. These
        //   errors classify as Transient (see `DeferError::classify_error`) so
        //   the outer retry layer will redrive the whole stack; consistency
        //   lives in the failed Result, not in the hook. Apply hooks are
        //   best-effort — see `FallibleHandler::after_commit` docs.
        match result {
            Ok(MessageDeferOutput::Inner(output)) => {
                self.handler.after_commit(context, Ok(output)).await;
            }
            Ok(MessageDeferOutput::Reloaded(output, completed)) => {
                self.complete(&context, completed).await;
                self.handler.after_commit(context, Ok(output)).await;
            }
            Ok(MessageDeferOutput::Skipped(completed)) => {
                self.complete(&context, completed).await;
            }
            Ok(MessageDeferOutput::Deferred(error)) => {
                self.handler.after_abort(context, Err(error)).await;
            }
            Err(DeferError::Handler(error)) => {
                self.handler.after_commit(context, Err(error)).await;
            }
            Err(DeferError::Rejected(error, completed)) => {
                self.complete(&context, completed).await;
                self.handler.after_commit(context, Err(error)).await;
            }
            Ok(MessageDeferOutput::NoInner) | Err(_) => {}
        }
    }

    async fn after_abort<C>(&self, context: C, result: Result<Self::Output, Self::Error>)
    where
        C: EventContext<Payload = T::Payload>,
    {
        // Symmetric to after_commit. Three notes:
        //   - An aborted fire drops its `Completed` token, so its messages stay
        //     in the queue and run again.
        //   - Deferred(e) still routes to after_abort(Err(e)) regardless of the
        //     outer commit/abort decision (a retry is coming via the deferred
        //     timer).
        //   - Store/Timer/Loader rescue-failure paths suppress the inner hook
        //     on purpose; the outer retry redrives the stack. See after_commit.
        match result {
            Ok(MessageDeferOutput::Inner(output) | MessageDeferOutput::Reloaded(output, _)) => {
                self.handler.after_abort(context, Ok(output)).await;
            }
            Ok(MessageDeferOutput::Deferred(error))
            | Err(DeferError::Handler(error) | DeferError::Rejected(error, _)) => {
                self.handler.after_abort(context, Err(error)).await;
            }
            Ok(MessageDeferOutput::NoInner | MessageDeferOutput::Skipped(_)) | Err(_) => {}
        }
    }

    async fn shutdown(self) {
        self.handler.shutdown().await;
    }
}

/// A run of a deferred key splits, so each message queues behind the key's
/// deferred messages alone.
impl<T, M, L, D> RunHandler for MessageDeferHandler<T, M, L, D>
where
    T: RunHandler<Payload = L::Payload>,
    M: MessageDeferStore,
    L: MessageLoader + 'static,
    D: DeferralDecider,
    L::Payload: crate::EventIdentity,
{
    async fn on_run<C>(
        &self,
        context: C,
        run: RunRecords<Self::Payload>,
    ) -> RunOutcome<Self::Payload, Self::Output, Self::Error>
    where
        C: EventContext<Payload = Self::Payload>,
    {
        match self.store.is_deferred(run.key()).await {
            Ok(None) => {
                let ran = self.handler.on_run(context, run).await;
                ran.map(MessageDeferOutput::Inner, DeferError::Handler)
            }
            _ => RunOutcome::split(SplitCause::Deferred, run),
        }
    }

    fn abort_alert(&self) -> Option<&RetryAlert> {
        self.handler.abort_alert()
    }
}
