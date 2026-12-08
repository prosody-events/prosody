//! The monopolization layer on the run path.

use std::convert::identity;

use quanta::Instant;

use super::{MonopolizationError, MonopolizationHandler};
use crate::TopicPartitionKey;
use crate::consumer::event_context::EventContext;
use crate::consumer::middleware::run::{Ran, RunHandler, RunMessages, SplitCause};
use crate::error::RetryAlert;

/// Checks a run once, at its start. A run of a key over the threshold splits
/// before any call, and each message then takes the check alone. A run of any
/// other key passes through. Each call of a run reports its handler time to
/// the detector, as a single message does, so a busy key cannot use runs to
/// escape the check.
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
        let tp_key = TopicPartitionKey::new(self.topic, self.partition, run.key().clone());
        if self.usage(&tp_key, Instant::now()).is_some() {
            return Ran::split(SplitCause::Monopolized, run);
        }

        let ran = self.handler.on_run(context, run).await;
        ran.map(identity, MonopolizationError::Handler)
    }

    fn abort_alert(&self) -> Option<&RetryAlert> {
        self.handler.abort_alert()
    }
}
