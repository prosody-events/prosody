//! The producer as the outbox of the sends that a handler holds.

use super::{ProducerError, ProsodyProducer};
use crate::batch::{
    Answer, BatchAccessError, CancelSignal, EnqueueError, Outbox, Record, SendError,
};
use crate::codec::SerializeBufGuard;
use crate::record::RecordId;
use crate::{Codec, EventIdentity, Topic};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::message::OwnedHeaders;
use rdkafka::util::Timeout;
use std::future::ready;
use std::sync::Arc;
use std::time::Duration;
use tracing::Span;

impl<C> Outbox<C::Payload> for Arc<ProsodyProducer<C>>
where
    C: Codec,
    C::Payload: EventIdentity,
{
    type Error = ProducerError<C::Error>;
    type SendError = SendError<C::Error>;

    fn hold(
        &self,
        topic: Topic,
        key: &str,
        id: RecordId,
        payload: C::Payload,
    ) -> Result<Record, Self::SendError> {
        let id = RecordId::of(payload.event_id(), id);

        // The held record owns its serialized bytes, in one allocation of
        // their exact size.
        let mut serialized = SerializeBufGuard::acquire();
        C::with_cached_local(|codec| codec.serialize(payload, &mut serialized))
            .map_err(SendError::Serialization)?;
        let payload = Some(serialized.as_slice().into());
        Ok(Record::new(topic, key, payload, id))
    }

    fn excise(&self, topic: Topic, key: &str, id: RecordId) -> Result<Record, BatchAccessError> {
        Ok(Record::new(topic, key, None, id))
    }

    fn send_timeout(&self) -> Option<Duration> {
        match self.send_timeout {
            Timeout::After(timeout) => Some(timeout),
            Timeout::Never => None,
        }
    }

    fn enqueue<'a>(
        &'a self,
        record: &'a Record,
        span: &Span,
    ) -> Result<impl Future<Output = Result<(), Self::Error>> + Send + 'a, EnqueueError<Self::Error>>
    {
        let built = self
            .record(
                OwnedHeaders::new_with_capacity(2),
                &record.topic,
                &record.key,
                &record.id,
                record.payload.as_deref(),
                span,
            )
            .map_err(EnqueueError::Failed)?;
        let delivery = self
            .producer
            .send_result(built)
            .map_err(|(error, _)| match error {
                KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull) => {
                    EnqueueError::Full(ProducerError::Kafka(error))
                }
                error => EnqueueError::Failed(ProducerError::Kafka(error)),
            })?;
        let span = span.clone();
        Ok(async move {
            let delivery = delivery
                .await
                .map_err(|_| KafkaError::Canceled)?
                .map_err(|(error, _)| error)?;
            self.delivered(&span, record.topic, record.key.clone(), &delivery);
            Ok(())
        })
    }

    fn stopped(&self) -> Self::Error {
        ProducerError::Kafka(KafkaError::Canceled)
    }

    /// No respond layer wraps it, so it has no route for an answer.
    fn answer(
        &self,
        _answer: Answer,
        _cancel: CancelSignal<'_>,
    ) -> impl Future<Output = ()> + Send {
        ready(())
    }
}
