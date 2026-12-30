use futures::{StreamExt, stream};
use tokio::task::coop::cooperative;
use tracing::{debug, warn};

use super::{MessageDeferHandler, MessageDeferOutput};
use crate::consumer::event_context::EventContext;
use crate::consumer::message::{ConsumerMessage, ConsumerRecord};
use crate::consumer::middleware::deduplication::{DedupIdentity, dedup_uuid_for_record};
use crate::consumer::middleware::defer::decider::DeferralDecider;
use crate::consumer::middleware::defer::error::{DeferError, DeferResult};
use crate::consumer::middleware::defer::message::store::MessageDeferStore;
use crate::consumer::middleware::handler::{HandlerMethod, OnExcise, OnMessage};
use crate::consumer::middleware::run::{ReloadRun, Tail};
use crate::{Key, Offset};
use uuid::Uuid;

use crate::consumer::middleware::{FallibleHandler, recovery_owns};
use crate::consumer::{DemandType, Keyed};
use crate::error::{ClassifyError, ErrorCategory};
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
    fn identity(&self) -> DedupIdentity<'_> {
        DedupIdentity {
            version: &self.dedup_version,
            group_id: &self.source,
            topic: self.topic.as_ref(),
            partition: self.partition,
        }
    }

    /// Select the head again on each attempt. A previous attempt can
    /// advance the queue before the timer commits.
    pub(super) async fn load_head<C>(
        &self,
        context: &C,
        key: &Key,
    ) -> DeferResult<Option<(ConsumerRecord<L::Payload>, u32, Uuid)>, M::Error, T::Error, L::Error>
    where
        C: EventContext<Payload = T::Payload>,
    {
        let Some((offset, count)) = self
            .store
            .get_next_deferred_message(key)
            .await
            .map_err(DeferError::Store)?
        else {
            self.store
                .delete_key(key)
                .await
                .map_err(DeferError::Store)?;
            return Ok(None);
        };
        let Some(record) = self
            .load_deferred_message(context, key, offset, count)
            .await?
        else {
            return Ok(None);
        };
        let id = dedup_uuid_for_record(self.identity(), &record);
        if let Ok(marker) = context.marker_identity() {
            marker.set_reload(Reload::Message(MessageMarker::new(id)));
        }
        Ok(Some((record, count, id)))
    }

    /// Take the available prefix without a wait for loader capacity.
    pub(super) async fn load_tail(
        &self,
        key: &Key,
        head: Offset,
        attempt: &ReloadRun<'_>,
    ) -> Tail<L::Payload> {
        let limit = attempt.limit - 1;
        let offsets = match self.store.offsets_after(key, head, limit).await {
            Ok(offsets) => offsets,
            Err(error) => {
                warn!(%key,"Prosody cannot read later offsets: {error}. Prosody retries only the head.");
                return Tail::new();
            }
        };
        let identity = self.identity();
        let loader = &self.loader;
        let length = attempt.before.map_or(offsets.len(), |failed| {
            offsets.partition_point(|&offset| offset < failed.offset)
        });
        let length = length.min(limit);
        if length == 0 {
            return Tail::new();
        }
        let mut records = Tail::with_capacity(length);
        let mut loads = stream::iter(offsets[..length].iter().copied())
            .map(|offset| cooperative(loader.try_load_message(self.topic, self.partition, offset)))
            .buffered(length);
        while let Some(Ok(record)) = loads.next().await {
            if record.key() != key || record.offset() != offsets[records.len()] {
                break;
            }
            let id = dedup_uuid_for_record(identity, &record);
            records.push((record, id));
        }
        records
    }

    async fn handle<H, C>(
        &self,
        context: C,
        message: ConsumerMessage<H::MessagePayload>,
        demand_type: DemandType,
    ) -> Result<MessageDeferOutput<T::Output, T::Error>, DeferError<M::Error, T::Error, L::Error>>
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

        if error.classify_error() != ErrorCategory::Transient || recovery_owns(&context) {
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
    type Error = DeferError<M::Error, T::Error, L::Error>;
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

        let Some((message, retry_count, _)) = self.load_head(&context, &trigger.key).await? else {
            return Ok(MessageDeferOutput::NoInner);
        };
        let demand = demand_type.retried(retry_count.saturating_add(1));
        self.retry_deferred_message(context, &trigger, retry_count, demand, message)
            .await
    }

    async fn after_commit<C>(&self, context: C, result: Result<Self::Output, Self::Error>)
    where
        C: EventContext<Payload = T::Payload>,
    {
        // Apply-hook routing (see module docs):
        // - Inner(o):    inner ran and succeeded           -> after_commit(Ok)
        // - Reloaded(o): a reload succeeded                -> dequeue,
        //   after_commit(Ok)
        // - NoInner:     no inner dispatch happened        -> suppress
        // - Deferred(e): inner ran, transient err deferred ->
        //   after_abort(Err(e)) (retry coming)
        // - Handler(e):  inner ran and surfaced an error   -> after_commit(Err)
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
            Ok(MessageDeferOutput::Reloaded(output, completion)) => {
                // A reload is rare, so the removal runs before the inner hook,
                // not beside it.
                completion.finish(self, &context).await;
                self.handler.after_commit(context, Ok(output)).await;
            }
            Ok(MessageDeferOutput::Deferred(error)) => {
                self.handler.after_abort(context, Err(error)).await;
            }
            Err(DeferError::Handler(error)) => {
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
        //   - Deferred(e) still routes to after_abort(Err(e)) regardless of the
        //     outer commit/abort decision (a retry is coming via the deferred
        //     timer).
        //   - Store/Timer/Loader rescue-failure paths suppress the inner hook
        //     on purpose; the outer retry redrives the stack. See after_commit.
        //   - Reloaded drops its completion, so the entry runs again.
        match result {
            Ok(MessageDeferOutput::Inner(output) | MessageDeferOutput::Reloaded(output, _)) => {
                self.handler.after_abort(context, Ok(output)).await;
            }
            Ok(MessageDeferOutput::Deferred(error)) | Err(DeferError::Handler(error)) => {
                self.handler.after_abort(context, Err(error)).await;
            }
            Ok(MessageDeferOutput::NoInner) | Err(_) => {}
        }
    }

    async fn shutdown(self) {
        self.handler.shutdown().await;
    }
}
