//! A deferred timer retries the earliest application timer for a key.
//! The queue keeps the selected delivery until settlement completes it.
//! A transient error leaves it eligible for the next retry.

use super::context::TimerDeferContext;
use super::replacement::ReplacementError;
use super::store::TimerDeferStore;
use crate::consumer::event_context::EventContext;
use crate::consumer::message::ConsumerMessage;
use crate::consumer::middleware::defer::config::DeferConfiguration;
use crate::consumer::middleware::defer::decider::DeferralDecider;
use crate::consumer::middleware::defer::error::DeferError;
use crate::consumer::middleware::run::{RunHandler, RunOutcome, RunRecords, SplitCause};
use crate::consumer::middleware::{FallibleHandler, Settlement, SettlementHandler};
use crate::consumer::{DemandType, Keyed};
use crate::error::{ClassifyError, ErrorCategory, RetryAlert};
use crate::state::session::MarkerAccessExt;
use crate::telemetry::partition::TelemetryPartitionSender;
use crate::timers::{TimerType, Trigger};
use crate::{Partition, Topic};
use std::sync::Arc;

mod operations;
mod transfer;

/// The result tells the handler which hook to call after settlement.
#[derive(Debug)]
pub enum TimerDeferOutput<O, E> {
    /// The inner handler produced an output. Forward the hook.
    Inner(O),
    /// The inner handler did not run. Skip both hooks.
    NoInner,
    /// A transient error deferred the delivery. Both hooks call `after_abort`.
    Deferred(E),
}

/// Per-partition handler wrapping an inner handler with timer defer logic.
///
/// Created by [`TimerDeferProvider`](super::middleware::TimerDeferProvider)
/// as part of a defer handler stack.
#[derive(Clone)]
pub struct TimerDeferHandler<T, S, D>
where
    S: TimerDeferStore,
    D: DeferralDecider,
{
    /// Inner handler to call for processing.
    pub(crate) handler: T,
    /// Store for deferred timers.
    pub(crate) store: S,
    /// Decider for deferral decisions.
    pub(crate) decider: D,
    /// Configuration for backoff and deferral behavior.
    pub(crate) config: DeferConfiguration,
    /// Topic this handler is processing.
    pub(crate) topic: Topic,
    /// Partition this handler is processing.
    pub(crate) partition: Partition,
    /// Telemetry sender for this partition.
    pub(crate) sender: TelemetryPartitionSender,
    /// Consumer group id used as source in telemetry events.
    pub(crate) source: Arc<str>,
}

impl<T, S, D> FallibleHandler for TimerDeferHandler<T, S, D>
where
    T: FallibleHandler,
    S: TimerDeferStore,
    D: DeferralDecider,
{
    type Error = DeferError<S::Error, T::Error>;
    /// Encodes the inner's outcome; drives apply-hook routing. See
    /// [`TimerDeferOutput`].
    type Output = TimerDeferOutput<T::Output, T::Error>;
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
        let wrapped_context =
            TimerDeferContext::new(context, self.store.clone(), message.key().clone());

        wrapped_context
            .run(|context| self.handler.on_message(context, message, demand_type))
            .await
            .map(TimerDeferOutput::Inner)
            .map_err(DeferError::Handler)
    }

    async fn on_excise<C>(
        &self,
        context: C,
        message: ConsumerMessage<()>,
        demand_type: DemandType,
    ) -> Result<Self::Output, Self::Error>
    where
        C: EventContext<Payload = Self::Payload>,
    {
        let key = message.key().clone();
        let context = TimerDeferContext::new(context, self.store.clone(), key);
        context
            .run(|context| self.handler.on_excise(context, message, demand_type))
            .await
            .map(TimerDeferOutput::Inner)
            .map_err(DeferError::Handler)
    }

    async fn on_timer<C>(
        &self,
        context: C,
        trigger: Trigger,
        demand_type: DemandType,
    ) -> Result<Self::Output, Self::Error>
    where
        C: EventContext<Payload = T::Payload>,
    {
        match trigger.timer_type {
            TimerType::DeferredTimer => {
                self.handle_deferred_timer(context, trigger, demand_type)
                    .await
            }
            TimerType::Application => {
                self.handle_application_timer(context, trigger, demand_type)
                    .await
            }
            // `DeferredMessage` is owned by the message-defer middleware:
            // forward it unchanged so that owner can act on it.
            // `StateRecovery` is handled by the partition loop before a
            // trigger reaches the middleware stack, so it does not normally
            // arrive here; it is matched alongside only as a defensive
            // pass-through.
            TimerType::DeferredMessage | TimerType::StateRecovery => {
                TimerDeferContext::new(context, self.store.clone(), trigger.key.clone())
                    .run(|context| self.handler.on_timer(context, trigger, demand_type))
                    .await
                    .map(TimerDeferOutput::Inner)
                    .map_err(DeferError::Handler)
            }
        }
        // Only a handler can reject a delivery. A permanent storage
        // failure must leave the source available to the next owner.
        .map_err(|error| match error {
            DeferError::Store(cause) if cause.classify_error() == ErrorCategory::Permanent => {
                DeferError::Timer(Box::new(ReplacementError::Store(cause)))
            }
            DeferError::Timer(cause) if cause.classify_error() == ErrorCategory::Permanent => {
                DeferError::Timer(Box::new(ReplacementError::Store(cause)))
            }
            other => other,
        })
    }

    async fn after_commit<C>(&self, context: C, result: Result<Self::Output, Self::Error>)
    where
        C: EventContext<Payload = T::Payload>,
    {
        let result = match result {
            Ok(TimerDeferOutput::Inner(output)) => Ok(output),
            Ok(deferred @ TimerDeferOutput::Deferred(_)) => {
                return self.after_abort(context, Ok(deferred)).await;
            }
            Err(DeferError::Handler(error)) => Err(error),
            Ok(TimerDeferOutput::NoInner) | Err(_) => return,
        };
        if let Ok(marker) = context.marker_identity()
            && let Some(key) = marker.timer_key()
        {
            let context = TimerDeferContext::new(context, self.store.clone(), key);
            context
                .run(|context| self.handler.after_commit(context, result))
                .await;
        } else {
            self.handler.after_commit(context, result).await;
        }
    }

    async fn after_abort<C>(&self, context: C, result: Result<Self::Output, Self::Error>)
    where
        C: EventContext<Payload = T::Payload>,
    {
        let result = match result {
            Ok(TimerDeferOutput::Inner(output)) => Ok(output),
            Ok(TimerDeferOutput::Deferred(error)) | Err(DeferError::Handler(error)) => Err(error),
            Ok(TimerDeferOutput::NoInner) | Err(_) => return,
        };
        if let Ok(marker) = context.marker_identity()
            && let Some(key) = marker.timer_key()
        {
            let context = TimerDeferContext::new(context, self.store.clone(), key);
            context
                .run(|context| self.handler.after_abort(context, result))
                .await;
        } else {
            self.handler.after_abort(context, result).await;
        }
    }

    async fn shutdown(self) {
        self.handler.shutdown().await;
    }
}

/// A run of a key with deferred timers splits, so each message meets the
/// deferred timers alone. A failed read also splits the run.
impl<T, S, D> RunHandler for TimerDeferHandler<T, S, D>
where
    T: RunHandler,
    S: TimerDeferStore,
    D: DeferralDecider,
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
                let context =
                    TimerDeferContext::new(context, self.store.clone(), run.key().clone());
                let ran = context
                    .run(|context| self.handler.on_run(context, run))
                    .await;
                ran.map(TimerDeferOutput::Inner, DeferError::Handler)
            }
            _ => RunOutcome::split(SplitCause::Deferred, run),
        }
    }

    fn abort_alert(&self) -> Option<&RetryAlert> {
        self.handler.abort_alert()
    }
}

impl<T, S, D> SettlementHandler for TimerDeferHandler<T, S, D>
where
    T: SettlementHandler,
    S: TimerDeferStore,
    D: DeferralDecider,
{
    fn settlement(result: Result<&Self::Output, &Self::Error>) -> Settlement {
        match result {
            // Inner ran: its result is the dispatch's outcome.
            Ok(TimerDeferOutput::Inner(output)) => T::settlement(Ok(output)),
            // Inner ran and its error surfaced.
            Err(DeferError::Handler(error)) => T::settlement(Err(error)),
            // `Deferred`/`NoInner` — parked for retry / queued behind /
            // orphan cleanup: the outcome lives in the defer queue, so
            // nothing here may stage or record. The error rows are the defer
            // layer's own rescue failing (store/timer/loader/backoff
            // computation) — a layer failure, never the event's outcome.
            Ok(TimerDeferOutput::Deferred(_) | TimerDeferOutput::NoInner)
            | Err(
                DeferError::Store(_)
                | DeferError::Timer(_)
                | DeferError::Loader(_)
                | DeferError::CompactTime(_),
            ) => Settlement::Bypassed,
        }
    }
}
