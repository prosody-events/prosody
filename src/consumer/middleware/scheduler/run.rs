//! The scheduler on the run path.

use std::future::Future;

use super::{SchedulerError, SchedulerHandler};
use crate::TopicPartitionKey;
use crate::batch::CallDiscarded;
use crate::consumer::DemandType;
use crate::consumer::Keyed;
use crate::consumer::event_context::EventContext;
use crate::consumer::message::ConsumerRecord;
use crate::consumer::middleware::run::{CallHandler, RunSource};
use uuid::Uuid;

/// Each call of a run takes a permit. The end takes its own permit, because
/// it runs the run's phases, and a permit failure fails the end. That failure
/// drops call 1's output, so call 1 gets no apply hook.
impl<T> CallHandler for SchedulerHandler<T>
where
    T: CallHandler,
{
    async fn call<C>(
        &self,
        context: C,
        record: ConsumerRecord<Self::Payload>,
        id: Uuid,
        demand: DemandType,
    ) -> Result<Self::Output, Self::Error>
    where
        C: EventContext<Payload = Self::Payload>,
    {
        let key = TopicPartitionKey::new(self.topic, self.partition, record.key().clone());
        let _permit = self.dispatcher.get_permit(key, demand).await?;
        self.handler
            .call(context, record, id, demand)
            .await
            .map_err(SchedulerError::Handler)
    }

    async fn end<C, R>(
        &self,
        context: C,
        run: &R,
        ran: usize,
        first: Self::Output,
    ) -> Result<Self::Output, Self::Error>
    where
        C: EventContext<Payload = Self::Payload>,
        R: RunSource,
    {
        let key = TopicPartitionKey::new(self.topic, self.partition, run.key().clone());
        let _permit = self.dispatcher.get_permit(key, run.demand(0)).await?;
        self.handler
            .end(context, run, ran, first)
            .await
            .map_err(SchedulerError::Handler)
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
