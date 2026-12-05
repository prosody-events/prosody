//! The producer as the outbox of the sends that a handler holds.

use super::{ProducerError, ProsodyProducer, compute_dedup_hash};
use crate::batch::{Enqueue, HoldError, HoldSendError, Outbox, Record};
use crate::codec::SerializeBufGuard;
use crate::{Codec, EventIdentity, Topic};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::message::OwnedHeaders;
use rdkafka::util::Timeout;
use std::sync::Arc;
use std::time::Duration;
use tracing::Span;

impl<C> Outbox<C::Payload> for Arc<ProsodyProducer<C>>
where
    C: Codec,
    C::Payload: EventIdentity,
{
    type Error = ProducerError<C::Error>;
    type SendError = HoldSendError<C::Error>;

    fn hold(
        &self,
        topic: Topic,
        key: &str,
        payload: C::Payload,
    ) -> Result<Option<Record>, Self::SendError> {
        let event_id = payload.event_id();
        let id = event_id.map(|event_id| compute_dedup_hash(&topic, key, event_id));
        if let (Some(hash), Some(event_id)) = (id, event_id)
            && self.skips(hash, event_id)
        {
            return Ok(None);
        }

        // The held record owns its serialized bytes, in one allocation of
        // their exact size.
        let mut serialized = SerializeBufGuard::acquire();
        C::with_cached_local(|codec| codec.serialize(payload, &mut serialized))
            .map_err(HoldSendError::Serialization)?;
        let payload = Some(serialized.as_slice().into());
        Ok(Some(Record::new(topic, key, payload, id)))
    }

    fn excise(&self, topic: Topic, key: &str) -> Result<Record, HoldError> {
        Ok(Record::new(topic, key, None, None))
    }

    fn sent(&self, id: u128) -> bool {
        self.idempotence_cache
            .as_ref()
            .is_some_and(|cache| cache.get(&id).is_some())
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
    ) -> Result<impl Future<Output = Result<(), Self::Error>> + Send + 'a, Enqueue<Self::Error>>
    {
        let headers = OwnedHeaders::new_with_capacity(1);
        let built = self
            .record(
                headers,
                &record.topic,
                &record.key,
                record.payload.as_deref(),
                span,
            )
            .map_err(Enqueue::Failed)?;
        let delivery = self
            .producer
            .send_result(built)
            .map_err(|(error, _)| match error {
                KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull) => {
                    Enqueue::Full(ProducerError::Kafka(error))
                }
                error => Enqueue::Failed(ProducerError::Kafka(error)),
            })?;
        let span = span.clone();
        Ok(async move {
            let delivery = delivery
                .await
                .map_err(|_| KafkaError::Canceled)?
                .map_err(|(error, _)| error)?;
            if let (Some(cache), Some(id)) = (&self.idempotence_cache, record.id) {
                cache.insert(id, ());
            }
            self.delivered(&span, record.topic, record.key.clone(), &delivery);
            Ok(())
        })
    }

    fn stopped(&self) -> Self::Error {
        ProducerError::Kafka(KafkaError::Canceled)
    }
}
