//! Timer defer handler for processing deferred timer retries.
//!
//! This module provides the [`TimerDeferHandler`] which wraps an inner handler
//! and intercepts `DeferredTimer` timer events to retry previously-failed
//! application timers.
//!
//! # Handler Flow
//!
//! 1. **Application Timer Fails**: Transient error on `on_timer` for
//!    `Application` type
//! 2. **Timer Deferred**: Store trigger in `deferred_timers`, schedule
//!    `DeferredTimer`
//! 3. **New Timers Queue**: Subsequent timers for same key queue behind failed
//!    one
//! 4. **Retry Fires**: `DeferredTimer` fires, load from store, retry inner
//!    handler
//! 5. **Success/Failure**: On success advance the queue after the commit, on
//!    transient re-defer, on permanent skip
//!
//! # Invariants
//!
//! 1. **Completion**: A key with a non-empty deferred queue has a scheduled
//!    retry timer. Every queue write follows the timer write that covers it. A
//!    failed timer write leaves the queue unchanged, and the redelivery repeats
//!    the step.
//!
//! # Apply hooks
//!
//! The inner is invoked at most once per dispatch. [`TimerDeferOutput`]
//! encodes the routing: `Inner` forwards the framework's chosen hook,
//! `Deferred` always fires `after_abort` (the original timer's retry is
//! coming even though this dispatch's own commit still advances — `Bypassed`,
//! no message marker records), and `NoInner` suppresses both. `Reloaded`
//! forwards the framework's chosen hook with `Ok`, and `after_commit` first
//! completes the current tag. A successor takes the row in that same write.

use super::context::TimerDeferContext;
use super::replacement::stop;
use super::store::{TimerConflict, TimerDeferStore};
use crate::Key;
use crate::consumer::event_context::EventContext;
use crate::consumer::message::ConsumerMessage;
use crate::consumer::middleware::defer::config::DeferConfiguration;
use crate::consumer::middleware::defer::decider::DeferralDecider;
use crate::consumer::middleware::defer::error::DeferError;
use crate::consumer::middleware::run::{RunHandler, RunOutcome, RunRecords, SplitCause};
use crate::consumer::middleware::{FallibleHandler, Settlement, SettlementHandler};
use crate::consumer::{DemandType, Keyed};
use crate::error::RetryAlert;
use crate::telemetry::partition::TelemetryPartitionSender;
use crate::timers::{TimerType, Trigger};
use crate::{Partition, Topic};
use std::sync::Arc;

mod completion;
mod operations;

pub use completion::Completion;

/// Output of [`TimerDeferHandler`] dispatches; drives apply-hook routing.
///
/// See the module-level apply-hooks section.
#[derive(Debug)]
pub enum TimerDeferOutput<O, E> {
    /// Inner ran and produced an output; forward the surrounding hook.
    Inner(O),
    /// A reload succeeded, and its queue entry waits for the commit.
    Reloaded(O, Completion),
    /// Inner did not run (orphan `DeferredTimer` or queue-append for an
    /// already-deferred key) — suppress both apply hooks.
    NoInner,
    /// Inner ran and returned a transient error captured for retry. Both
    /// hooks fire `after_abort(Err(e))`: the `DeferredTimer` will
    /// re-dispatch the same logical event.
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

impl<T: FallibleHandler, S: TimerDeferStore, D: DeferralDecider> TimerDeferHandler<T, S, D> {
    /// A later dispatch can overwrite the last marker of a committed timer.
    /// Check the queue before any call if admission skipped evidence.
    async fn check_admission<C: EventContext>(
        &self,
        context: &C,
        key: &Key,
    ) -> Result<(), DeferError<S::Error, T::Error>> {
        if !context.incomplete_admission() {
            return Ok(());
        }
        let error = match self.store.has_pending(key).await {
            Ok(false) => return Ok(()),
            Ok(true) => DeferError::Timer(Box::new(TimerConflict::Pending)),
            Err(error) => DeferError::Store(error),
        };
        stop(context);
        Err(error)
    }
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
        self.check_admission(&context, message.key()).await?;
        let wrapped_context =
            TimerDeferContext::new(context, self.store.clone(), message.key().clone());

        self.handler
            .on_message(wrapped_context, message, demand_type)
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
        self.check_admission(&context, message.key()).await?;
        let key = message.key().clone();
        let context = TimerDeferContext::new(context, self.store.clone(), key);
        self.handler
            .on_excise(context, message, demand_type)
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
        self.check_admission(&context, &trigger.key).await?;
        let key = trigger.key.clone();
        let wrap = |context| TimerDeferContext::new(context, self.store.clone(), key);

        match trigger.timer_type {
            TimerType::DeferredTimer => {
                self.handle_deferred_timer(context, trigger, demand_type)
                    .await
            }
            TimerType::Application => {
                self.handle_application_timer(wrap(context), trigger, demand_type)
                    .await
            }
            // `DeferredMessage` is owned by the message-defer middleware:
            // forward it unchanged so that owner can act on it.
            // `StateRecovery` is handled by the partition loop before a
            // trigger reaches the middleware stack, so it does not normally
            // arrive here; it is matched alongside only as a defensive
            // pass-through.
            TimerType::DeferredMessage | TimerType::StateRecovery => self
                .handler
                .on_timer(wrap(context), trigger, demand_type)
                .await
                .map(TimerDeferOutput::Inner)
                .map_err(DeferError::Handler),
        }
    }

    async fn after_commit<C>(&self, context: C, result: Result<Self::Output, Self::Error>)
    where
        C: EventContext<Payload = T::Payload>,
    {
        // Apply-hook routing (see module docs):
        // - Inner(o):     inner ran and succeeded         -> after_commit(Ok)
        // - Reloaded(o):  a reload succeeded              -> dequeue,
        //   after_commit(Ok)
        // - NoInner:      no inner dispatch happened      -> suppress
        // - Deferred(e):  inner ran, transient err swallowed by defer ->
        //   after_abort(Err(e)) (a retry is coming)
        // - Handler(e):   inner ran and surfaced an error -> after_commit(Err)
        // - Store/Timer/...: defer-layer error before/after inner work; no
        //   inner apply work to forward -> suppress.
        match result {
            Ok(TimerDeferOutput::Inner(output)) => {
                self.handler.after_commit(context, Ok(output)).await;
            }
            Ok(TimerDeferOutput::Reloaded(output, completion)) => {
                let key = completion.finish(self, &context).await;
                let context = TimerDeferContext::new(context, self.store.clone(), key);
                self.handler.after_commit(context, Ok(output)).await;
            }
            Ok(TimerDeferOutput::Deferred(inner_err)) => {
                self.handler.after_abort(context, Err(inner_err)).await;
            }
            Err(DeferError::Handler(error)) => {
                self.handler.after_commit(context, Err(error)).await;
            }
            Ok(TimerDeferOutput::NoInner) | Err(_) => {}
        }
    }

    async fn after_abort<C>(&self, context: C, result: Result<Self::Output, Self::Error>)
    where
        C: EventContext<Payload = T::Payload>,
    {
        // Symmetric to after_commit. The only twist: Deferred(e) still
        // routes to after_abort(Err(e)) on the inner — the inner's prior
        // dispatch is being rolled back regardless of whether the outer
        // commit/abort decision advanced this dispatch's own commit.
        // `Reloaded` drops its completion, so the entry runs again.
        match result {
            Ok(TimerDeferOutput::Inner(output) | TimerDeferOutput::Reloaded(output, _)) => {
                self.handler.after_abort(context, Ok(output)).await;
            }
            Ok(TimerDeferOutput::Deferred(inner_err)) => {
                self.handler.after_abort(context, Err(inner_err)).await;
            }
            Err(DeferError::Handler(error)) => {
                self.handler.after_abort(context, Err(error)).await;
            }
            Ok(TimerDeferOutput::NoInner) | Err(_) => {}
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
                let ran = self.handler.on_run(context, run).await;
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
            Ok(TimerDeferOutput::Inner(output) | TimerDeferOutput::Reloaded(output, _)) => {
                T::settlement(Ok(output))
            }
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
