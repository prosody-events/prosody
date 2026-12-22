use std::fmt::Debug;
use std::iter::once;
use std::ops::ControlFlow;

use tracing::debug;
use uuid::Uuid;

use super::{Completed, HandlerResult, MessageDeferHandler, MessageDeferOutput, Reload};
use crate::EventIdentity;
use crate::consumer::DemandType;
use crate::consumer::event_context::EventContext;
use crate::consumer::message::{ConsumerMessage, ConsumerRecord};
use crate::consumer::middleware::FallibleHandler;
use crate::consumer::middleware::deduplication::{DedupIdentity, dedup_uuid_for_record};
use crate::consumer::middleware::defer::decider::DeferralDecider;
use crate::consumer::middleware::defer::error::DeferError;
use crate::consumer::middleware::defer::message::store::MessageDeferStore;
use crate::consumer::middleware::handler::{OnExcise, OnMessage};
use crate::consumer::middleware::run::{Outputs, RunHandler, RunOutcome, RunSource, SplitCause};
use crate::error::{ClassifyError, RetryAlert};
use crate::loader::MessageLoader;
use crate::state::session::{self, MarkerAccessExt, MessageMarker};
use crate::telemetry::event::TimerEventType;
use crate::timers::{TimerType, Trigger};

impl<T, M, L, D> MessageDeferHandler<T, M, L, D>
where
    M: MessageDeferStore,
    L: MessageLoader,
    D: DeferralDecider,
{
    /// The dedup identity of the partition, with which the reload path
    /// derives the dedup id of each reloaded message.
    pub(super) fn identity(&self) -> DedupIdentity<'_> {
        DedupIdentity {
            version: &self.dedup_version,
            group_id: &self.source,
            topic: self.topic.as_ref(),
            partition: self.partition,
        }
    }

    /// Sets the dedup id of the loaded head `record` as the reload identity
    /// of the session, and returns it. Each load of a head sets it, after the
    /// load and before the inner dispatch. So the dedup filter and the record
    /// of settle read the id of the head while the session stages under the
    /// timer's event. A context with no session sets nothing.
    pub(super) fn set_reload<C, P>(&self, context: &C, record: &ConsumerRecord<P>) -> Uuid
    where
        C: EventContext,
        P: EventIdentity,
    {
        let id = dedup_uuid_for_record(self.identity(), record);
        if let Ok(marker) = context.marker_identity() {
            marker.set_reload(session::Reload::Message(MessageMarker::new(id)));
        }
        id
    }

    /// Emits the dispatch event of the firing of `trigger`.
    pub(super) fn timer_dispatched(&self, trigger: &Trigger, demand: DemandType) {
        let Trigger {
            key,
            time,
            timer_type,
            ..
        } = trigger;
        let source = self.source.clone();
        self.sender
            .timer_dispatched(key.clone(), *time, *timer_type, demand, source);
    }

    /// Emits the result event of the firing of `trigger`: a success, or the
    /// failure `error`.
    pub(super) fn timer_result<E: ClassifyError + Debug>(
        &self,
        trigger: &Trigger,
        demand: DemandType,
        error: Option<&E>,
    ) {
        let Trigger {
            key,
            time,
            timer_type,
            ..
        } = trigger;
        let (key, source) = (key.clone(), self.source.clone());
        let Some(error) = error else {
            self.sender
                .timer_succeeded(key, *time, *timer_type, demand, source);
            return;
        };
        let failed = TimerEventType::Failed {
            demand_type: demand,
            error_category: error.classify_error(),
            exception: format!("{error:?}").into_boxed_str(),
        };
        self.sender
            .emit_timer(failed, key, *time, *timer_type, source);
    }

    /// Reloads the queue head of the key of the retry timer `trigger`, alone.
    async fn reload_head<C>(
        &self,
        context: C,
        trigger: Trigger,
        demand_type: DemandType,
    ) -> HandlerResult<MessageDeferOutput<T::Output, T::Error>, T, M, L>
    where
        T: FallibleHandler<Payload = L::Payload>,
        L: 'static,
        L::Payload: EventIdentity,
        C: EventContext<Payload = T::Payload>,
    {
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

        self.set_reload(&context, &message);
        // The reload releases the span and the loader permit of the message
        // when it ends, so a clone that the handler keeps holds no permit.
        let _scope = message.process_scope();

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
}

impl<T, M, L, D> FallibleHandler for MessageDeferHandler<T, M, L, D>
where
    T: FallibleHandler<Payload = L::Payload>,
    M: MessageDeferStore,
    L: MessageLoader + 'static,
    D: DeferralDecider,
    L::Payload: EventIdentity,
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
    /// A failed step of the layer is [`DeferError::Fire`].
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

        self.reload_head(context, trigger, demand_type)
            .await
            .map_err(DeferError::in_fire)
    }

    async fn after_commit<C>(&self, context: C, result: Result<Self::Output, Self::Error>)
    where
        C: EventContext<Payload = T::Payload>,
    {
        // Apply-hook routing (see module docs):
        // - Inner(o):       inner ran and succeeded            -> after_commit(Ok)
        // - Reloaded(r):    remove the messages, then for each -> after_commit(Ok),
        //   then for a discarded call                          -> after_abort(Err)
        // - Skipped(c):     remove the message                 -> suppress
        // - NoInner:        no inner dispatch happened         -> suppress
        // - Deferred(e):    inner ran, transient err deferred  -> after_abort(Err(e))
        //   (retry coming)
        // - Handler(e):     inner ran and surfaced an error    -> after_commit(Err)
        // - Rejected(e, c): remove the message, then           -> after_commit(Err)
        // - Store/Timer/Loader/Fire: a step of the defer layer failed. Suppress the
        //   inner hook, also when the inner ran on this dispatch. A failed step of a
        //   fire never commits its trigger (see `DeferError::Fire`), so the safety of
        //   the queue never depends on a hook. Apply hooks are best-effort: see the
        //   `FallibleHandler::after_commit` docs.
        match result {
            Ok(MessageDeferOutput::Inner(output)) => {
                self.handler.after_commit(context, Ok(output)).await;
            }
            Ok(MessageDeferOutput::Reloaded(reload)) => {
                let Reload {
                    outputs: Outputs { first, rest },
                    discarded,
                    completed,
                } = reload;
                self.complete(&context, completed).await;
                for output in once(first).chain(rest) {
                    self.handler.after_commit(context.clone(), Ok(output)).await;
                }
                if let Some(error) = discarded {
                    self.handler.after_abort(context, Err(error)).await;
                }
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
        //   - An aborted fire drops its `Completed` token, so its messages stay in the
        //     queue and run again.
        //   - Deferred(e) still routes to after_abort(Err(e)) regardless of the outer
        //     commit/abort decision (a retry is coming via the deferred timer).
        //   - A failed step of the defer layer suppresses the inner hook on
        //     purpose. See after_commit.
        match result {
            Ok(MessageDeferOutput::Inner(output)) => {
                self.handler.after_abort(context, Ok(output)).await;
            }
            Ok(MessageDeferOutput::Reloaded(reload)) => {
                let Reload {
                    outputs: Outputs { first, rest },
                    discarded,
                    ..
                } = reload;
                if let Some(error) = discarded {
                    self.handler.after_abort(context.clone(), Err(error)).await;
                }
                for output in rest.into_iter().rev().chain(once(first)) {
                    self.handler.after_abort(context.clone(), Ok(output)).await;
                }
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
    L::Payload: EventIdentity,
{
    async fn on_run<C, R>(&self, context: C, run: R) -> RunOutcome<R, Self::Output, Self::Error>
    where
        C: EventContext<Payload = Self::Payload>,
        R: RunSource<Payload = Self::Payload>,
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
