//! The monopolization layer on the run path.

use futures::Stream;
use std::convert::identity;

use quanta::Instant;

use super::{MonopolizationError, MonopolizationHandler};
use crate::TopicPartitionKey;
use crate::consumer::event_context::EventContext;
use crate::consumer::middleware::run::{Loaded, RunHandler, RunOutcome, RunRecords, SplitCause};
use crate::error::RetryAlert;

/// Checks a run once, at its start. A run of a key over the threshold splits
/// before any call, and each message then takes the check alone. Each call of
/// a run reports its handler time to the detector, as a single message does.
/// A busy key cannot use runs to escape the check.
impl<T> RunHandler for MonopolizationHandler<T>
where
    T: RunHandler,
{
    async fn on_run<C>(
        &self,
        context: C,
        run: &mut RunRecords<Self::Payload>,
        tail: impl Stream<Item = Loaded<Self::Payload>> + Send,
    ) -> RunOutcome<T::Output, Self::Error>
    where
        C: EventContext<Payload = Self::Payload>,
    {
        let tp_key = TopicPartitionKey::new(self.topic, self.partition, run.key().clone());
        let now = Instant::now();
        if run.calls == 1 {
            if let Some(error) = self.check_monopolization(&tp_key, now) {
                return RunOutcome::Split(SplitCause::CallFailed, vec![Err(error)]);
            }
        } else if self.usage(&tp_key, now).is_some() {
            return RunOutcome::Split(SplitCause::Monopolized, Vec::new());
        }

        let ran = self.handler.on_run(context, run, tail).await;
        ran.map(identity, MonopolizationError::Handler)
    }

    fn abort_alert(&self) -> Option<&RetryAlert> {
        self.handler.abort_alert()
    }
}
