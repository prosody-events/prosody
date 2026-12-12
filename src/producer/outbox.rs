//! The producer as the outbox of the sends that a handler holds.

use super::{ProducerError, ProsodyProducer};
use crate::batch::{
    Answer, BatchAccessError, CancelSignal, EnqueueError, Outbox, Record, SendError,
};
use crate::codec::SerializeBufGuard;
use crate::record::{RECORD_ID_HEADER, RecordId};
use crate::{Codec, EventIdentity, Topic};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::message::{Header, OwnedHeaders};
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
        payload: C::Payload,
    ) -> Result<Record, Self::SendError> {
        let id = payload.event_id().map(RecordId::from);

        // The held record owns its serialized bytes, in one allocation of
        // their exact size.
        let mut serialized = SerializeBufGuard::acquire();
        C::with_cached_local(|codec| codec.serialize(payload, &mut serialized))
            .map_err(SendError::Serialization)?;
        let payload = Some(serialized.as_slice().into());
        Ok(Record::new(topic, key, payload, id))
    }

    fn excise(&self, topic: Topic, key: &str) -> Result<Record, BatchAccessError> {
        Ok(Record::new(topic, key, None, None))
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
        let mut headers = OwnedHeaders::new_with_capacity(2);
        if let Some(id) = &record.id {
            headers = headers.insert(Header {
                key: RECORD_ID_HEADER,
                value: Some(id.as_str()),
            });
        }
        let built = self
            .record(
                headers,
                &record.topic,
                &record.key,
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
