//! Handler lifecycle telemetry middleware.
//!
//! Records handler invocation events for observability and monitoring. Captures
//! metrics like execution time, success/failure rates, and error
//! classifications without affecting the processing flow.
//!
//! Message telemetry represents Kafka record work. It includes message and
//! excise records because both use the same offset lifecycle.
//!
//! # Execution Order
//!
//! **Request Path:**
//! 1. **Record handler invocation** - Log start of processing
//! 2. Pass control to inner middleware layers
//!
//! **Response Path:**
//! 1. Receive result from inner layers
//! 2. **Record handler completion**: log success or failure at the time the
//!    handler call returned
//! 3. Pass original result through unchanged
//!
//! The `Succeeded` and `Failed` events show the result of the wrapped call as
//! it returns to this layer. They do not show whether the dispatch is final.
//! The handler forwards both apply hooks to the inner handler unchanged, and
//! records no event for them.
//!
//! # Telemetry Events
//!
//! - **Handler Invoked**: When processing begins
//! - **Handler Succeeded**: When the handler invocation returns `Ok` at this
//!   layer (work-level outcome; not a commit/abort signal)
//! - **Handler Failed**: When the handler invocation returns `Err` at this
//!   layer, with error category (work-level outcome; not a commit/abort signal)
//! - **Execution Time**: Duration of the handler call. The batch phases at the
//!   end of the attempt do not count.
//! - **Partition Context**: Which topic-partition was processed
//!
//! # Usage
//!
//! Position for visibility across the whole pipeline — typically just inside
//! the scheduler, wrapping cancellation and retry. See the
//! [module docs](crate::consumer::middleware) for a worked composition example.

use tracing::debug;

use crate::batch::{CallDiscarded, phase_start};
use crate::consumer::DemandType;
use crate::consumer::Keyed;
use crate::consumer::event_context::EventContext;
use crate::consumer::message::{ConsumerMessage, ConsumerRecord};
use crate::consumer::middleware::handler::{HandlerMethod, OnExcise, OnMessage};
use crate::consumer::middleware::run::{CallHandler, RunRecords};
use crate::consumer::middleware::{
    FallibleHandler, FallibleHandlerProvider, HandlerMiddleware, Settlement, SettlementHandler,
};
use crate::error::ClassifyError;
use crate::telemetry::event::TimerEventType;
use crate::telemetry::{Telemetry, partition::TelemetryPartitionSender};
use crate::timers::Trigger;
use crate::{Key, Offset, Partition, Topic};
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

/// Middleware that records telemetry events during message processing.
#[derive(Clone, Debug)]
pub struct TelemetryMiddleware {
    telemetry: Telemetry,
    source: Arc<str>,
}

/// A provider that records telemetry events during message processing.
#[derive(Clone, Debug)]
pub struct TelemetryProvider<T> {
    provider: T,
    telemetry: Telemetry,
    source: Arc<str>,
}

/// A handler that records telemetry events during message processing.
///
/// Wraps another handler and adds telemetry recording capabilities while
/// preserving the original processing behavior and error handling.
#[derive(Clone, Debug)]
pub struct TelemetryHandler<T> {
    handler: T,
    sender: TelemetryPartitionSender,
    source: Arc<str>,
}

impl TelemetryMiddleware {
    /// Creates a new `TelemetryMiddleware` from the telemetry system and the
    /// consumer `group_id` used as the source identifier in emitted events.
    #[must_use]
    pub fn new(telemetry: Telemetry, source: Arc<str>) -> Self {
        Self { telemetry, source }
    }
}

impl<P: Send + Sync + 'static> HandlerMiddleware<P> for TelemetryMiddleware {
    type Provider<T>
        = TelemetryProvider<T>
    where
        T: FallibleHandlerProvider,
        T::Handler: FallibleHandler<Payload = P>;

    fn with_provider<T>(&self, provider: T) -> Self::Provider<T>
    where
        T: FallibleHandlerProvider,
        T::Handler: FallibleHandler<Payload = P>,
    {
        TelemetryProvider {
            provider,
            telemetry: self.telemetry.clone(),
            source: self.source.clone(),
        }
    }
}

impl<T> FallibleHandlerProvider for TelemetryProvider<T>
where
    T: FallibleHandlerProvider,
{
    type Handler = TelemetryHandler<T::Handler>;

    fn handler_for_partition(&self, topic: Topic, partition: Partition) -> Self::Handler {
        let partition_sender = self.telemetry.partition_sender(topic, partition);
        TelemetryHandler {
            handler: self.provider.handler_for_partition(topic, partition),
            sender: partition_sender,
            source: self.source.clone(),
        }
    }
}

impl<T> TelemetryHandler<T>
where
    T: FallibleHandler,
{
    async fn handle<H, C>(
        &self,
        context: C,
        message: ConsumerMessage<H::MessagePayload>,
        demand_type: DemandType,
    ) -> Result<T::Output, T::Error>
    where
        H: HandlerMethod<T>,
        C: EventContext<Payload = T::Payload>,
    {
        let key = message.key().clone();
        let offset = message.offset();
        self.sender.handler_invoked(key.clone(), demand_type);
        self.sender
            .message_dispatched(key.clone(), offset, demand_type, self.source.clone());
        let result = H::call(&self.handler, context.clone(), message, demand_type).await;
        self.handler_ended(key.clone(), demand_type, &context, &result);
        self.message_ended(key, offset, demand_type, &result);
        result
    }

    /// Reports how a handler call ended, without the time of its phases.
    fn handler_ended<C: EventContext>(
        &self,
        key: Key,
        demand_type: DemandType,
        context: &C,
        result: &Result<T::Output, T::Error>,
    ) {
        let phases = phase_start(context).map_or(Duration::ZERO, |start| start.elapsed());
        self.sender.handler_ended(key, demand_type, phases, result);
    }

    /// Reports how the message at `offset` ended.
    fn message_ended(
        &self,
        key: Key,
        offset: Offset,
        demand_type: DemandType,
        result: &Result<T::Output, T::Error>,
    ) {
        let source = self.source.clone();
        match result {
            Ok(_) => self
                .sender
                .message_succeeded(key, offset, demand_type, source),
            Err(error) => self.sender.message_failed(
                key,
                offset,
                demand_type,
                source,
                error.classify_error(),
                format!("{error:?}").into_boxed_str(),
            ),
        }
    }
}

/// Each call of a run reports its handler events. The end reports its own
/// handler events, and then the outcome of each record of the run. The end
/// runs only the phases, so its handler interval ends where it starts.
impl<T> CallHandler for TelemetryHandler<T>
where
    T: CallHandler,
{
    async fn call<C>(
        &self,
        context: C,
        record: ConsumerRecord<Self::Payload>,
        demand_type: DemandType,
    ) -> Result<Self::Output, Self::Error>
    where
        C: EventContext<Payload = Self::Payload>,
    {
        let key = record.key().clone();
        self.sender.handler_invoked(key.clone(), demand_type);
        self.sender.message_dispatched(
            key.clone(),
            record.offset(),
            demand_type,
            self.source.clone(),
        );
        let offset = record.offset();
        let result = self
            .handler
            .call(context.clone(), record, demand_type)
            .await;
        if result.is_err() && matches!(demand_type, DemandType::Failure { .. }) {
            self.message_ended(key.clone(), offset, demand_type, &result);
        }
        self.handler_ended(key, demand_type, &context, &result);
        result
    }

    async fn end<C>(
        &self,
        context: C,
        run: &RunRecords<Self::Payload>,
        ran: usize,
        first: Self::Output,
    ) -> Result<Self::Output, Self::Error>
    where
        C: EventContext<Payload = Self::Payload>,
    {
        let demand_type = run.demand(0);
        let key = run.key().clone();
        self.sender.handler_invoked(key.clone(), demand_type);
        let result = self.handler.end(context.clone(), run, ran, first).await;
        for (index, source) in run.records[..ran].iter().enumerate() {
            self.message_ended(
                source.key().clone(),
                source.offset(),
                run.demand(index),
                &result,
            );
        }
        self.handler_ended(key, demand_type, &context, &result);
        result
    }

    fn discard<C>(&self, context: C) -> impl Future<Output = Option<CallDiscarded>> + Send
    where
        C: EventContext<Payload = Self::Payload>,
    {
        self.handler.discard(context)
    }

    fn abort<C>(&self, context: C) -> impl Future<Output = ()> + Send
    where
        C: EventContext<Payload = Self::Payload>,
    {
        self.handler.abort(context)
    }

    fn clear<C: EventContext>(&self, context: &C) {
        self.handler.clear(context);
    }
}

impl<T> FallibleHandler for TelemetryHandler<T>
where
    T: FallibleHandler,
{
    type Error = T::Error;
    type Output = T::Output;
    type Payload = T::Payload;

    /// Processes a message and records telemetry events for handler lifecycle,
    /// passing through the wrapped handler's result (and error) unchanged.
    ///
    /// Records the following events:
    /// - `HandlerInvoked` when the handler is called
    /// - `HandlerSucceeded` when the handler completes successfully
    /// - `HandlerFailed` when the handler returns an error
    async fn on_message<C>(
        &self,
        context: C,
        message: ConsumerMessage<Self::Payload>,
        demand_type: DemandType,
    ) -> Result<Self::Output, Self::Error>
    where
        C: EventContext<Payload = Self::Payload>,
    {
        self.handle::<OnMessage, _>(context, message, demand_type)
            .await
    }

    /// Records telemetry for an excise record.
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

    /// Records invocation, success, and failure telemetry for a timer.
    async fn on_timer<C>(
        &self,
        context: C,
        trigger: Trigger,
        demand_type: DemandType,
    ) -> Result<Self::Output, Self::Error>
    where
        C: EventContext<Payload = Self::Payload>,
    {
        let key = trigger.key.clone();
        let scheduled_time = trigger.time;
        let timer_type = trigger.timer_type;

        // Record handler invocation
        self.sender.handler_invoked(key.clone(), demand_type);

        // Emit timer dispatched
        self.sender.timer_dispatched(
            key.clone(),
            scheduled_time,
            timer_type,
            demand_type,
            self.source.clone(),
        );

        // Process the timer with the wrapped handler
        let result = self
            .handler
            .on_timer(context.clone(), trigger, demand_type)
            .await;

        // Record success or failure
        self.handler_ended(key.clone(), demand_type, &context, &result);
        match &result {
            Ok(_) => self.sender.timer_succeeded(
                key,
                scheduled_time,
                timer_type,
                demand_type,
                self.source.clone(),
            ),
            Err(e) => self.sender.emit_timer(
                TimerEventType::Failed {
                    demand_type,
                    error_category: e.classify_error(),
                    exception: format!("{e:?}").into_boxed_str(),
                },
                key,
                scheduled_time,
                timer_type,
                self.source.clone(),
            ),
        }

        result
    }

    async fn after_commit<C>(&self, context: C, result: Result<Self::Output, Self::Error>)
    where
        C: EventContext<Payload = Self::Payload>,
    {
        self.handler.after_commit(context, result).await;
    }

    async fn after_abort<C>(&self, context: C, result: Result<Self::Output, Self::Error>)
    where
        C: EventContext<Payload = Self::Payload>,
    {
        self.handler.after_abort(context, result).await;
    }

    async fn shutdown(self) {
        debug!("shutting down telemetry handler");

        // No telemetry-specific state to clean up (sender is shared)
        // Cascade shutdown to the inner handler
        self.handler.shutdown().await;
    }
}

impl<T> SettlementHandler for TelemetryHandler<T>
where
    T: SettlementHandler,
{
    /// Pass-through: telemetry adds no Output or error variants of its own.
    fn settlement(result: Result<&Self::Output, &Self::Error>) -> Settlement {
        T::settlement(result)
    }
}

#[cfg(test)]
mod tests;
