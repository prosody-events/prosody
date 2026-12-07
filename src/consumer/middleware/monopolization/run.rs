//! The monopolization layer on the run path.

use std::convert::identity;

use super::{MonopolizationError, MonopolizationHandler};
use crate::consumer::event_context::EventContext;
use crate::consumer::middleware::run::{Ran, RunHandler, RunMessages};
use crate::error::RetryAlert;

/// A run passes through. Pipeline mode refuses runs while detection is on,
/// so the detection never measures a run.
impl<T> RunHandler for MonopolizationHandler<T>
where
    T: RunHandler,
{
    async fn on_run<C>(
        &self,
        context: C,
        run: RunMessages<Self::Payload>,
    ) -> Ran<Self::Payload, T::Output, Self::Error>
    where
        C: EventContext<Payload = Self::Payload>,
    {
        let ran = self.handler.on_run(context, run).await;
        ran.map(identity, MonopolizationError::Handler)
    }

    fn abort_alert(&self) -> Option<&RetryAlert> {
        self.handler.abort_alert()
    }
}
