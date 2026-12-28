use std::convert::Infallible;
use std::fmt::Display;
use std::io::Error as IoError;

use super::{ClassifyError, ErrorCategory, FallibleHandler, One, SettlementHandler, settle};
use crate::consumer::event_context::EventContext;
use crate::consumer::message::UncommittedMessage;
use crate::consumer::{DemandType, EventHandler};
use crate::timers::UncommittedTimer;
use tracing::debug;

/// Runs a fallible handler through the shared settlement boundary.
/// Each invocation produces one result and one apply hook.
/// The leaf stages each successful attempt. A successful final result promotes
/// that stage, records dedup, then commits the source. A bypassed result
/// restores the stage and commits the source without dedup.
/// Permanent errors record dedup best-effort; transient errors commit without
/// it. Terminal errors abort the source.
/// [`RetryHandler`](crate::consumer::middleware::retry::RetryHandler) uses the
/// same boundary. The internal settlement classification decides whether a
/// result needs settlement.
pub trait FallibleEventHandler: FallibleHandler {
    /// Called when message processing fails.
    fn on_message_error(&self, _error: &Self::Error) {}

    /// Called when timer processing fails.
    fn on_timer_error(&self, _error: &Self::Error) {}
}

impl<T> EventHandler for T
where
    T: FallibleEventHandler + SettlementHandler,
{
    type Payload = T::Payload;

    async fn on_message<C>(
        &self,
        context: C,
        message: UncommittedMessage<Self::Payload>,
        demand_type: DemandType,
    ) where
        C: EventContext<Payload = T::Payload>,
    {
        // Invoke the inner FallibleHandler once, then pass its single result
        // to the shared settle boundary. `settle` fires one apply hook, so
        // the per-invocation invariant holds.
        let (inner_message, uncommitted_offset) = message.into_inner();
        let result =
            FallibleHandler::on_message(self, context.clone(), inner_message, demand_type).await;
        if let Some(error) = reported(&context, &result) {
            self.on_message_error(error);
        }
        settle(self, context, One(uncommitted_offset, result)).await;
    }

    async fn on_excise<C>(
        &self,
        context: C,
        message: UncommittedMessage<()>,
        demand_type: DemandType,
    ) where
        C: EventContext<Payload = T::Payload>,
    {
        let (message, uncommitted_offset) = message.into_inner();
        let result = FallibleHandler::on_excise(self, context.clone(), message, demand_type).await;
        if let Some(error) = reported(&context, &result) {
            self.on_message_error(error);
        }
        settle(self, context, One(uncommitted_offset, result)).await;
    }

    async fn on_timer<C, U>(&self, context: C, timer: U, demand_type: DemandType)
    where
        C: EventContext<Payload = T::Payload>,
        U: UncommittedTimer,
    {
        let (trigger, uncommitted_timer) = timer.into_inner();
        let result = FallibleHandler::on_timer(self, context.clone(), trigger, demand_type).await;
        if let Some(error) = reported(&context, &result) {
            self.on_timer_error(error);
        }
        settle(self, context, One(uncommitted_timer, result)).await;
    }

    async fn shutdown(self) {
        FallibleHandler::shutdown(self).await;
    }
}

/// The error of `result` that the handler must report. A `Terminal` abort
/// during a shutdown is routine: the source does not commit, and the next owner
/// processes the event again. So it logs at debug here.
fn reported<'a, C, T, E>(context: &C, result: &'a Result<T, E>) -> Option<&'a E>
where
    C: EventContext,
    E: ClassifyError + Display,
{
    let error = result.as_ref().err()?;
    if context.is_shutdown() && error.classify_error() == ErrorCategory::Terminal {
        debug!("Prosody dropped an event, because the partition is shutting down: {error:#}");
        return None;
    }
    Some(error)
}

impl ClassifyError for Infallible {
    fn classify_error(&self) -> ErrorCategory {
        ErrorCategory::Terminal
    }
}

impl ClassifyError for IoError {
    fn classify_error(&self) -> ErrorCategory {
        ErrorCategory::Transient
    }
}
