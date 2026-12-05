//! The scheduler on the run path.

use std::future::Future;

use super::{SchedulerError, SchedulerHandler};
use crate::TopicPartitionKey;
use crate::consumer::event_context::EventContext;
use crate::consumer::message::ConsumerMessage;
use crate::consumer::middleware::handler::OnCall;
use crate::consumer::middleware::run::RunCall;
use crate::consumer::{DemandType, Keyed};
use crate::state::marker::RunList;

/// Each call of a run takes a permit, and so does its end, because the end
/// runs the run's phases.
impl<T> RunCall for SchedulerHandler<T>
where
    T: RunCall,
{
    async fn call<C>(
        &self,
        context: C,
        message: ConsumerMessage<Self::Payload>,
    ) -> Result<Self::Output, Self::Error>
    where
        C: EventContext<Payload = Self::Payload>,
    {
        self.handle::<OnCall, _>(context, message, DemandType::Normal)
            .await
    }

    async fn end<C>(
        &self,
        context: C,
        messages: &[ConsumerMessage<Self::Payload>],
        list: RunList,
        first: Self::Output,
    ) -> Result<Self::Output, Self::Error>
    where
        C: EventContext<Payload = Self::Payload>,
    {
        let key = messages.first().map(|message| message.key().clone());
        let key = key.map(|key| TopicPartitionKey::new(self.topic, self.partition, key));
        let _permit = match key {
            Some(key) => Some(self.dispatcher.get_permit(key, DemandType::Normal).await?),
            None => None,
        };
        self.handler
            .end(context, messages, list, first)
            .await
            .map_err(SchedulerError::Handler)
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
