//! Kafka producer implementation with support for distributed tracing.
//!
//! This module provides a high-level abstraction for producing messages to
//! Kafka topics. It handles configuration, message serialization, and injection
//! of OpenTelemetry context for distributed tracing.

use crate::batch::{EnqueueError, Record};
use crate::kafka::LogContext;
use educe::Educe;
use opentelemetry::propagation::{TextMapCompositePropagator, TextMapPropagator};
use rdkafka::client::Client;
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::message::{Header, OwnedHeaders};
use rdkafka::producer::future_producer::Delivery;
use rdkafka::producer::future_producer::FutureProducerContext;
use rdkafka::producer::{FutureProducer, FutureRecord, Producer};
use rdkafka::util::Timeout;
use std::sync::Arc;
use std::time::{Duration, SystemTime, SystemTimeError, UNIX_EPOCH};
use tracing::{Span, instrument};
use tracing_opentelemetry::OpenTelemetrySpanExt;
use validator::Validate;

use crate::codec::{JsonCodec, SerializeBufGuard};
use crate::producer::injector::RecordInjector;
use crate::propagator::new_propagator;
use crate::record::{RECORD_ID_HEADER, RecordId};
use crate::telemetry::sender::TelemetrySender;
use crate::{Codec, EventIdentity, Key, SOURCE_SYSTEM_HEADER, Topic};
use std::marker::PhantomData;
use tracing::field::debug;

mod config;
mod error;
// The transactional producer measures records with it. Until the consumer
// sends transactions, only its tests compile it.
#[cfg(test)]
mod header;
mod injector;
mod outbox;
// The consumer will send transactions through this module. Until then, only
// its tests compile it.
#[cfg(test)]
mod transaction;

#[cfg(test)]
pub(crate) use header::header_bytes;

use config::client_config;
pub use config::{
    ProducerConfiguration, ProducerConfigurationBuilder, ProducerConfigurationBuilderError,
};
pub use error::ProducerError;

/// High-level Kafka producer implementation.
///
/// `ProsodyProducer` handles message serialization and OpenTelemetry context
/// propagation.
///
/// The producer sends every record that a caller gives it. It enqueues the
/// records of one caller in call order, and the idempotent Kafka producer
/// keeps that order in each topic-partition. So the last record of a key on
/// the topic is the last record that its caller sent. Do not add a filter
/// that skips a record here: a skip can leave an earlier record as the last
/// record of its key.
///
/// The producer can be configured in three operational modes:
/// - Pipeline: Focuses on reliable delivery with indefinite retries
/// - Low-latency: Balances speed and reliability with configurable timeouts
/// - Best-effort: Optimized for throughput with reasonable timeout defaults
#[derive(Educe)]
#[educe(Debug)]
pub struct ProsodyProducer<C: Codec = JsonCodec> {
    /// Timeout for send operations.
    send_timeout: Timeout,

    /// Name of producing system.
    source_system: Box<str>,

    /// Underlying Kafka producer.
    #[educe(Debug(ignore))]
    producer: FutureProducer<LogContext>,

    /// OpenTelemetry context propagator.
    #[educe(Debug(ignore))]
    propagator: TextMapCompositePropagator,

    /// Telemetry sender for emitting producer events.
    #[educe(Debug(ignore))]
    telemetry: TelemetrySender,

    /// Codec marker (variance-correct phantom; does not add `C: Send + Sync`).
    _codec: PhantomData<fn() -> C>,
}

impl<C: Codec> Clone for ProsodyProducer<C> {
    fn clone(&self) -> Self {
        Self {
            send_timeout: self.send_timeout,
            source_system: self.source_system.clone(),
            producer: self.producer.clone(),
            propagator: new_propagator(),
            telemetry: self.telemetry.clone(),
            _codec: PhantomData,
        }
    }
}

impl<C: Codec> ProsodyProducer<C> {
    /// Creates a new `ProsodyProducer` instance.
    ///
    /// # Errors
    ///
    /// Returns a `ProducerError` if:
    /// - The configuration is invalid
    /// - The hostname cannot be retrieved
    /// - The Kafka producer cannot be created
    pub fn new(
        config: &ProducerConfiguration,
        telemetry: TelemetrySender,
    ) -> Result<Self, ProducerError<C::Error>> {
        config.validate()?;

        let send_timeout = config.send_timeout.map_or(Timeout::Never, Timeout::After);

        Ok(Self {
            send_timeout,
            source_system: config.source_system.clone().into_boxed_str(),
            producer: client_config(config)?.create_with_context(LogContext)?,
            propagator: new_propagator(),
            telemetry,
            _codec: PhantomData,
        })
    }

    /// Creates a new `ProsodyProducer` instance for pipeline processing.
    ///
    /// This configuration sets the send timeout to `None`, allowing for
    /// indefinite retries.
    ///
    /// # Errors
    ///
    /// Returns a `ProducerError` if the producer creation fails.
    pub fn pipeline_producer(
        mut config: ProducerConfiguration,
        telemetry: TelemetrySender,
    ) -> Result<Self, ProducerError<C::Error>> {
        config.send_timeout = None;
        Self::new(&config, telemetry)
    }

    /// Creates a new `ProsodyProducer` instance optimized for low latency.
    ///
    /// This configuration ensures a send timeout is set, defaulting to 1 second
    /// if not specified.
    pub(crate) fn low_latency_producer(
        mut config: ProducerConfiguration,
        telemetry: TelemetrySender,
    ) -> Result<Self, ProducerError<C::Error>> {
        if config.send_timeout.is_none() {
            config.send_timeout = Some(Duration::from_secs(1));
        }
        Self::new(&config, telemetry)
    }

    /// Creates a new `ProsodyProducer` instance optimized for best-effort.
    ///
    /// Best-effort construction has the same send-timeout defaulting as
    /// [`Self::low_latency_producer`]; the two modes are distinguished
    /// elsewhere (retry/monopolization wiring), not at producer construction.
    pub(crate) fn best_effort_producer(
        config: ProducerConfiguration,
        telemetry: TelemetrySender,
    ) -> Result<Self, ProducerError<C::Error>> {
        Self::low_latency_producer(config, telemetry)
    }

    /// Sends a message to a Kafka topic.
    ///
    /// The record's identity is the payload's event id. A payload without one
    /// takes a new random identity. Each retry inside this call keeps the
    /// identity, but each call sends a new record.
    ///
    /// # Errors
    ///
    /// Returns a `ProducerError` if:
    /// - The payload cannot be serialized
    /// - The system time cannot be retrieved
    /// - The Kafka send operation fails
    pub async fn send<'a, H>(
        &self,
        headers: H,
        topic: Topic,
        key: &str,
        payload: C::Payload,
    ) -> Result<(), ProducerError<C::Error>>
    where
        H: IntoIterator<Item = (&'static str, &'a str), IntoIter: ExactSizeIterator>,
        C::Payload: EventIdentity,
    {
        let headers = owned_headers(headers);
        self.send_owned(headers, topic, key, |_| RecordId::fresh(), payload)
            .await
    }

    /// Sends a message with headers that the caller already owns. Its
    /// identity is the payload's event id, else `id` of the serialized
    /// payload. See [`RecordId::of`].
    #[instrument(
        name = "send",
        skip(self, topic, headers, id, payload),
        fields(otel.kind = "producer", messaging.system = "kafka", topic = topic.as_ref(), key = %key, payload_size, partition, offset, timestamp),
        err(level = "warn")
    )]
    pub(crate) async fn send_owned(
        &self,
        headers: OwnedHeaders,
        topic: Topic,
        key: &str,
        id: impl FnOnce(&[u8]) -> RecordId + Send,
        payload: C::Payload,
    ) -> Result<(), ProducerError<C::Error>>
    where
        C::Payload: EventIdentity,
    {
        let key: Key = key.into();

        // Serialize the payload using a thread-local cached codec into a
        // thread-local buffer. The guard returns the buffer to the TLS slot on
        // drop, preserving its capacity across calls.
        let mut serialized = SerializeBufGuard::acquire();
        let id = RecordId::of::<C>(payload, &mut serialized, id)
            .map_err(ProducerError::Serialization)?;

        // Recorded as i64: the OTel layer exports signed ints as typed Int
        // attributes but stringifies unsigned values through their Debug form.
        // A payload beyond i64 cannot exist; leave the field unrecorded rather
        // than invent a value.
        if let Ok(payload_size) = i64::try_from(serialized.len()) {
            Span::current().record("payload_size", payload_size);
        }

        self.send_record(headers, topic, key, &id, Some(serialized.as_slice()))
            .await
    }

    /// Sends an excise record with the specified key and no payload. It takes
    /// a new random identity, as [`Self::send`] describes.
    ///
    /// # Errors
    ///
    /// Returns a `ProducerError` if the system clock or Kafka send fails.
    pub async fn excise<'a, H>(
        &'a self,
        headers: H,
        topic: Topic,
        key: &str,
    ) -> Result<(), ProducerError<C::Error>>
    where
        H: IntoIterator<Item = (&'static str, &'a str), IntoIter: ExactSizeIterator>,
    {
        let headers = owned_headers(headers);
        self.excise_owned(headers, topic, key, RecordId::fresh())
            .await
    }

    /// Sends an excise record with identity `id` and headers that the caller
    /// already owns.
    #[instrument(
        name = "excise",
        skip(self, topic, headers, id),
        fields(otel.kind = "producer", messaging.system = "kafka", topic = topic.as_ref(), key = %key, partition, offset, timestamp),
        err(level = "warn")
    )]
    pub(crate) async fn excise_owned(
        &self,
        headers: OwnedHeaders,
        topic: Topic,
        key: &str,
        id: RecordId,
    ) -> Result<(), ProducerError<C::Error>> {
        self.send_record(headers, topic, key.into(), &id, None)
            .await
    }

    async fn send_record(
        &self,
        headers: OwnedHeaders,
        topic: Topic,
        key: Key,
        id: &RecordId,
        payload: Option<&[u8]>,
    ) -> Result<(), ProducerError<C::Error>> {
        let span = Span::current();
        let record = self.record(headers, &topic, &key, id, payload, &span)?;
        let delivery = self
            .producer
            .send(record, self.send_timeout)
            .await
            .map_err(|(error, _)| ProducerError::Kafka(error))?;
        self.delivered(&span, topic, key, &delivery);
        Ok(())
    }

    /// Builds a Kafka record with the source system header, the identity
    /// header of `id`, and the trace context of `span`.
    fn record<'a>(
        &self,
        mut headers: OwnedHeaders,
        topic: &'a Topic,
        key: &'a Key,
        id: &RecordId,
        payload: Option<&'a [u8]>,
        span: &Span,
    ) -> Result<FutureRecord<'a, str, [u8]>, SystemTimeError> {
        let mut record = FutureRecord::to(topic)
            .key(key.as_ref())
            .timestamp(SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis() as i64);
        if let Some(payload) = payload {
            record = record.payload(payload);
        }

        headers = headers
            .insert(Header {
                key: SOURCE_SYSTEM_HEADER,
                value: Some(self.source_system.as_bytes()),
            })
            .insert(Header {
                key: RECORD_ID_HEADER,
                value: Some(id.as_str()),
            });
        record.headers = Some(headers);
        self.propagator
            .inject_context(&span.context(), &mut RecordInjector::new(&mut record));
        Ok(record)
    }

    /// Enqueues the held `record` now, with the trace context of `span`. The
    /// returned future resolves to its delivery when the broker confirms it.
    ///
    /// # Errors
    ///
    /// Returns [`EnqueueError::Full`] when the producer queue has no room.
    fn enqueue_held<'a, E>(
        &'a self,
        record: &'a Record,
        span: &Span,
    ) -> Result<impl Future<Output = Result<Delivery, E>> + Send + 'a, EnqueueError<E>>
    where
        E: From<KafkaError> + From<SystemTimeError>,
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
            .map_err(|error| EnqueueError::Failed(error.into()))?;
        let delivery = self
            .producer
            .send_result(built)
            .map_err(|(error, _)| match error {
                KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull) => {
                    EnqueueError::Full(error.into())
                }
                error => EnqueueError::Failed(error.into()),
            })?;
        let span = span.clone();
        Ok(async move {
            let delivery = delivery
                .await
                .map_err(|_| KafkaError::Canceled)?
                .map_err(|(error, _)| error)?;
            self.delivered(&span, record.topic, record.key.clone(), &delivery);
            Ok(delivery)
        })
    }

    /// Records a confirmed delivery on `span`, and emits the producer's
    /// telemetry event.
    fn delivered(&self, span: &Span, topic: Topic, key: Key, delivery: &Delivery) {
        span.record("partition", delivery.partition)
            .record("offset", delivery.offset)
            .record("timestamp", debug(delivery.timestamp));
        self.telemetry.message_sent(
            topic,
            delivery.partition,
            delivery.offset,
            key,
            Arc::from(self.source_system.as_ref()),
        );
    }

    /// The outbox of a leaf's held sends. It shares this producer's queue.
    pub(crate) fn outbox(&self) -> Arc<Self> {
        Arc::new(self.clone())
    }

    /// Retrieves the underlying Kafka client.
    ///
    /// This method is primarily used for internal purposes like checking topic
    /// existence.
    pub(crate) fn kafka_client(&self) -> &Client<FutureProducerContext<LogContext>> {
        self.producer.client()
    }
}

/// The owned form of `headers`, with room for the two headers that each record
/// adds.
pub(crate) fn owned_headers<'a, H>(headers: H) -> OwnedHeaders
where
    H: IntoIterator<Item = (&'static str, &'a str), IntoIter: ExactSizeIterator>,
{
    let headers = headers.into_iter();
    let owned = OwnedHeaders::new_with_capacity(headers.len() + 2);
    headers.fold(owned, |owned, (key, value)| {
        owned.insert(Header {
            key,
            value: Some(value.as_bytes()),
        })
    })
}
