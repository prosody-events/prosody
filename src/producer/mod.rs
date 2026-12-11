//! Kafka producer implementation with support for distributed tracing.
//!
//! This module provides a high-level abstraction for producing messages to
//! Kafka topics. It handles configuration, message serialization, and injection
//! of OpenTelemetry context for distributed tracing.

use crate::kafka::LogContext;
use educe::Educe;
use opentelemetry::propagation::{TextMapCompositePropagator, TextMapPropagator};
use quick_cache::sync::Cache;
use rdkafka::client::Client;
use rdkafka::message::{Header, OwnedHeaders};
use rdkafka::producer::future_producer::Delivery;
use rdkafka::producer::future_producer::FutureProducerContext;
use rdkafka::producer::{FutureProducer, FutureRecord, Producer};
use rdkafka::util::Timeout;
use std::hash::Hasher;
use std::num::NonZeroUsize;
use std::ops::ControlFlow;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tracing::{Span, info_span, instrument};
use tracing_opentelemetry::OpenTelemetrySpanExt;
use validator::Validate;
use xxhash_rust::xxh3::Xxh3Default;

use crate::codec::{JsonCodec, SerializeBufGuard};
use crate::producer::injector::RecordInjector;
use crate::propagator::new_propagator;
use crate::telemetry::sender::TelemetrySender;
use crate::{Codec, EventIdentity, Key, SOURCE_SYSTEM_HEADER, Topic};
use std::marker::PhantomData;
use tracing::field::debug;
use tracing::info;

mod config;
mod error;
mod injector;
mod outbox;

use config::client_config;
pub use config::{
    ProducerConfiguration, ProducerConfigurationBuilder, ProducerConfigurationBuilderError,
};
pub use error::ProducerError;

/// High-level Kafka producer implementation.
///
/// `ProsodyProducer` handles message serialization, OpenTelemetry context
/// propagation, and provides idempotent delivery semantics through an optional
/// cache.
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

    /// Idempotence cache for deduplicating messages.
    idempotence_cache: Option<Arc<Cache<u128, ()>>>,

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
            idempotence_cache: self.idempotence_cache.clone(),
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

        let idempotence_cache = NonZeroUsize::new(config.idempotence_cache_size)
            .map(|size| Arc::new(Cache::new(size.into())));

        Ok(Self {
            send_timeout,
            source_system: config.source_system.clone().into_boxed_str(),
            producer: client_config(config)?.create_with_context(LogContext)?,
            idempotence_cache,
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
        let headers = headers.into_iter();
        let mut owned = OwnedHeaders::new_with_capacity(headers.len() + 1);
        for (key, value) in headers {
            owned = owned.insert(Header {
                key,
                value: Some(value.as_bytes()),
            });
        }
        self.send_owned(owned, topic, key, payload).await
    }

    /// Sends a message with headers that the caller already owns.
    #[instrument(
        name = "send",
        skip(self, topic, headers, payload),
        fields(otel.kind = "producer", messaging.system = "kafka", topic = topic.as_ref(), key = %key, payload_size, partition, offset, timestamp),
        err(level = "warn")
    )]
    pub(crate) async fn send_owned(
        &self,
        headers: OwnedHeaders,
        topic: Topic,
        key: &str,
        payload: C::Payload,
    ) -> Result<(), ProducerError<C::Error>>
    where
        C::Payload: EventIdentity,
    {
        let ControlFlow::Continue(dedup_hash) = self.dedup(&topic, key, payload.event_id()) else {
            return Ok(());
        };
        let key: Key = key.into();

        // Serialize the payload using a thread-local cached codec into a
        // thread-local buffer. The guard returns the buffer to the TLS slot on
        // drop, preserving its capacity across calls.
        let mut serialized = SerializeBufGuard::acquire();
        C::with_cached_local(|codec| codec.serialize(payload, &mut serialized))
            .map_err(ProducerError::Serialization)?;

        // Recorded as i64: the OTel layer exports signed ints as typed Int
        // attributes but stringifies unsigned values through their Debug form.
        // A payload beyond i64 cannot exist; leave the field unrecorded rather
        // than invent a value.
        if let Ok(payload_size) = i64::try_from(serialized.len()) {
            Span::current().record("payload_size", payload_size);
        }

        self.send_record(headers, topic, key, Some(serialized.as_slice()))
            .await?;

        // Update the idempotence cache if needed
        if let (Some(cache), Some(hash)) = (&self.idempotence_cache, dedup_hash) {
            cache.insert(hash, ());
        }
        Ok(())
    }

    /// Sends an excise record with the specified key and no payload.
    ///
    /// # Errors
    ///
    /// Returns a `ProducerError` if the system clock or Kafka send fails.
    #[instrument(
        skip(self, topic, headers),
        fields(otel.kind = "producer", messaging.system = "kafka", topic = topic.as_ref(), key = %key, partition, offset, timestamp),
        err(level = "warn")
    )]
    pub async fn excise<'a, H>(
        &'a self,
        headers: H,
        topic: Topic,
        key: &str,
    ) -> Result<(), ProducerError<C::Error>>
    where
        H: IntoIterator<Item = (&'static str, &'a str), IntoIter: ExactSizeIterator>,
    {
        let headers = headers.into_iter();
        let mut owned = OwnedHeaders::new_with_capacity(headers.len() + 1);
        for (key, value) in headers {
            owned = owned.insert(Header {
                key,
                value: Some(value.as_bytes()),
            });
        }
        self.excise_owned(owned, topic, key).await
    }

    /// Sends an excise record with headers that the caller already owns.
    pub(crate) async fn excise_owned(
        &self,
        headers: OwnedHeaders,
        topic: Topic,
        key: &str,
    ) -> Result<(), ProducerError<C::Error>> {
        self.send_record(headers, topic, key.into(), None).await
    }

    async fn send_record(
        &self,
        headers: OwnedHeaders,
        topic: Topic,
        key: Key,
        payload: Option<&[u8]>,
    ) -> Result<(), ProducerError<C::Error>> {
        let span = Span::current();
        let record = self.record(headers, &topic, &key, payload, &span)?;
        let delivery = self
            .producer
            .send(record, self.send_timeout)
            .await
            .map_err(|(error, _)| ProducerError::Kafka(error))?;
        self.delivered(&span, topic, key, &delivery);
        Ok(())
    }

    /// The duplicate hash of a record with `event_id` for `topic` and `key`.
    /// It is `None` without an event id or a duplicate cache. Breaks, and
    /// logs the skip, when the cache holds the hash.
    fn dedup(
        &self,
        topic: &Topic,
        key: &str,
        event_id: Option<&str>,
    ) -> ControlFlow<(), Option<u128>> {
        let (Some(cache), Some(event_id)) = (&self.idempotence_cache, event_id) else {
            return ControlFlow::Continue(None);
        };
        let hash = compute_dedup_hash(topic, key, event_id);
        if cache.get(&hash).is_none() {
            return ControlFlow::Continue(Some(hash));
        }
        let span = info_span!("message.filtered", reason = "duplicate-event-id", event_id);
        span.in_scope(|| {
            info!(
                event_id,
                "Prosody skipped a record that its producer already sent. No action is needed."
            );
        });
        ControlFlow::Break(())
    }

    /// Builds a Kafka record with the source system header and the trace
    /// context of `span`.
    fn record<'a>(
        &self,
        mut headers: OwnedHeaders,
        topic: &'a Topic,
        key: &'a Key,
        payload: Option<&'a [u8]>,
        span: &Span,
    ) -> Result<FutureRecord<'a, str, [u8]>, ProducerError<C::Error>> {
        let mut record = FutureRecord::to(topic)
            .key(key.as_ref())
            .timestamp(SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis() as i64);
        if let Some(payload) = payload {
            record = record.payload(payload);
        }

        headers = headers.insert(Header {
            key: SOURCE_SYSTEM_HEADER,
            value: Some(self.source_system.as_bytes()),
        });
        record.headers = Some(headers);
        self.propagator
            .inject_context(&span.context(), &mut RecordInjector::new(&mut record));
        Ok(record)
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

    /// The outbox of a leaf's held sends. It shares this producer's queue
    /// and duplicate cache.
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

/// The duplicate hash of a record with `event_id` for `topic` and `key`.
fn compute_dedup_hash(topic: &Topic, key: &str, event_id: &str) -> u128 {
    let mut hasher = Xxh3Default::new();
    hasher.write_u32(topic.len() as u32);
    hasher.write(topic.as_bytes());
    hasher.write_u32(key.len() as u32);
    hasher.write(key.as_bytes());
    hasher.write_u32(event_id.len() as u32);
    hasher.write(event_id.as_bytes());
    hasher.digest128()
}
