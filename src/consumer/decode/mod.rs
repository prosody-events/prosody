//! Decoding and validation of Kafka messages.
//!
//! This module provides functionality for converting rdkafka's
//! `BorrowedMessage` into Prosody's [`DecodedMessage`] type. The decoding
//! process includes:
//!
//! - Distributed tracing context extraction
//! - Message header parsing (source system, and the reserved response headers)
//! - Payload parsing via the configured codec
//! - Key extraction and UTF-8 validation
//! - Timestamp resolution from Kafka metadata
//!
//! The main entry point is [`decode_record`]. It selects the record type from
//! payload presence, performs all validation, and returns `None` if the
//! record is invalid. A decoded record does not depend on the reader.

use chrono::{MappedLocalTime, TimeZone, Utc};
use internment::Intern;
use opentelemetry::Context;
use opentelemetry::propagation::{TextMapCompositePropagator, TextMapPropagator};
use rdkafka::message::{BorrowedMessage, Headers};
use rdkafka::{Message, Timestamp};
use std::str;
use std::sync::Arc;
use tokio::sync::OwnedSemaphorePermit;
use tracing::{Span, error};

use crate::consumer::extractor::MessageExtractor;
use crate::consumer::message::{ConsumerMessage, ConsumerMessageValue, ConsumerRecord};
use crate::otel::SpanRelation;
use crate::peer::response::headers::{RequestHeaders, parse_result_request};
use crate::subsystem::SubsystemName;
use crate::{
    Codec, Key, Offset, Partition, SOURCE_SYSTEM_HEADER, SourceSystem, Topic, related_span,
};

#[cfg(test)]
mod tests;

/// A decoded Kafka record before its consumer message is constructed.
///
/// The record holds no live span and no reader state. Its value carries the
/// producer's trace context and the full validated request, so one decoded
/// record serves every reader. Each reader builds its own span and derives its
/// own request in [`Self::into_record`].
#[derive(Debug)]
pub enum DecodedRecord<P> {
    /// A record with a decoded payload.
    Message(Arc<ConsumerMessageValue<P>>),
    /// A record with no payload.
    Excise(Arc<ConsumerMessageValue<()>>),
}

/// The payload-independent fields a record span is built from.
///
/// Both record variants expose the same metadata, so one span builder
/// serves both. Payload access stays impossible by construction.
#[derive(Clone, Copy)]
pub(crate) struct RecordMeta<'a> {
    pub(crate) parent_context: &'a Context,
    pub(crate) topic: Topic,
    pub(crate) partition: Partition,
    pub(crate) offset: Offset,
    pub(crate) key: &'a Key,
}

impl<'a> RecordMeta<'a> {
    /// Borrows the metadata of one record value.
    pub(crate) fn of<P>(value: &'a ConsumerMessageValue<P>) -> Self {
        Self {
            parent_context: &value.parent_context,
            topic: value.topic,
            partition: value.partition,
            offset: value.offset,
            key: &value.key,
        }
    }

    /// Starts the "receive" span of a record and relates it to the producer's
    /// trace context.
    pub(crate) fn receive_span(self, relation: SpanRelation) -> Span {
        related_span!(
            relation,
            self.parent_context.clone(),
            "receive",
            messaging.system = "kafka",
            partition = self.partition,
            offset = self.offset,
            topic = %self.topic,
            key = %self.key,
        )
    }
}

impl<P> Clone for DecodedRecord<P> {
    fn clone(&self) -> Self {
        match self {
            Self::Message(value) => Self::Message(Arc::clone(value)),
            Self::Excise(value) => Self::Excise(Arc::clone(value)),
        }
    }
}

impl<P> DecodedRecord<P> {
    /// Borrows the metadata that a record span uses, for either variant.
    pub(crate) fn meta(&self) -> RecordMeta<'_> {
        match self {
            Self::Message(value) => RecordMeta::of(value),
            Self::Excise(value) => RecordMeta::of(value),
        }
    }

    /// Builds the consumer record that one reader processes.
    ///
    /// `responder` is the subsystem the reader answers for. See
    /// [`ConsumerMessage::from_decoded`].
    pub(crate) fn into_record(
        self,
        permit: OwnedSemaphorePermit,
        responder: Option<&SubsystemName>,
        span: impl FnOnce(RecordMeta<'_>) -> Span,
    ) -> ConsumerRecord<P> {
        let span = span(self.meta());
        match self {
            Self::Message(value) => ConsumerRecord::Message(ConsumerMessage::from_decoded(
                value, responder, span, permit,
            )),
            Self::Excise(value) => ConsumerRecord::Excise(ConsumerMessage::from_decoded(
                value, responder, span, permit,
            )),
        }
    }
}

impl<P> From<&ConsumerRecord<P>> for DecodedRecord<P> {
    fn from(record: &ConsumerRecord<P>) -> Self {
        match record {
            ConsumerRecord::Message(message) => Self::Message(Arc::clone(message.value())),
            ConsumerRecord::Excise(message) => Self::Excise(Arc::clone(message.value())),
        }
    }
}

/// Reads the subsystem that a consumer answers result requests for.
///
/// Every partition reads through its own clone of one reader.
pub(crate) trait ResultRequestReader: Clone + Send + Sync {
    /// The subsystem this consumer answers for, or `None` when it answers none.
    fn responder(&self) -> Option<&SubsystemName>;
}

/// Answers no result request.
#[derive(Clone, Copy)]
pub(crate) struct IgnoreRequests;

/// Decodes and validates a Kafka message.
///
/// `message` is taken as `&mut` so the codec can parse the payload in place
/// via `payload_mut`, avoiding a copy; its payload bytes are left in an
/// unspecified state after this call.
fn decode_message<C: Codec>(
    message: &mut BorrowedMessage,
    propagator: &TextMapCompositePropagator,
    codec: &mut C,
) -> Option<Arc<ConsumerMessageValue<C::Payload>>> {
    // SAFETY: librdkafka does not formally promise the payload is mutable,
    // but on the consumer poll path:
    //   - `on_consume` interceptors run inside `rd_kafka_message_setup` before
    //     the message is returned to the application, so no librdkafka-internal
    //     code reads these bytes after delivery.
    //   - The payload occupies a disjoint slice of the refcounted fetch buffer;
    //     mutating it cannot corrupt sibling messages.
    //   - `decode_message` is the only site in the crate that reads the
    //     borrowed payload bytes, so the codec's destructive parse cannot
    //     affect downstream code.
    // The audit boundary is the rdkafka version resolved in `Cargo.lock`, not
    // `Cargo.toml` (which uses caret semver and accepts any 0.39.x via
    // `cargo update`). Re-audit on any rdkafka bump, including patch updates.
    #[allow(unsafe_code)]
    let payload_bytes = (unsafe { message.payload_mut() })?;
    let payload = match codec.deserialize(payload_bytes) {
        Ok(payload) => payload,
        Err(error) => {
            error!("invalid payload: {error:#}; discarding message");
            return None;
        }
    };

    decode_value(message, propagator, payload)
}

/// Decodes a message or excise record, and selects the record type from
/// payload presence. Returns `None` for a record that does not validate.
pub(crate) fn decode_record<C: Codec>(
    message: &mut BorrowedMessage,
    propagator: &TextMapCompositePropagator,
    codec: &mut C,
) -> Option<DecodedRecord<C::Payload>> {
    if message.payload().is_some() {
        decode_message(message, propagator, codec).map(DecodedRecord::Message)
    } else {
        decode_value(message, propagator, ()).map(DecodedRecord::Excise)
    }
}

fn decode_value<P>(
    message: &BorrowedMessage,
    propagator: &TextMapCompositePropagator,
    payload: P,
) -> Option<Arc<ConsumerMessageValue<P>>> {
    let topic: Topic = Intern::from(message.topic());
    let partition = message.partition();
    let offset = message.offset();

    let parent_context = propagator.extract(&MessageExtractor::new(message));

    let source_system = extract_source_system(message);
    let request = read_request(message);
    let timestamp = resolve_timestamp(message);

    let Some(key_data) = message.key() else {
        error!(
            topic = %topic,
            partition = partition,
            offset = offset,
            "missing key; discarding message"
        );
        return None;
    };

    let key = match str::from_utf8(key_data) {
        Ok(key_str) => key_str.into(),
        Err(error) => {
            error!(
                topic = %topic,
                partition = partition,
                offset = offset,
                "invalid key encoding: {error:#}; discarding message"
            );
            return None;
        }
    };

    Some(Arc::new(ConsumerMessageValue {
        source_system,
        topic,
        partition,
        offset,
        key,
        timestamp,
        payload,
        request,
        parent_context,
    }))
}

/// Extracts the source system header from a Kafka message.
///
/// Logs an error if the header value is invalid UTF-8 and treats it as absent.
fn extract_source_system(message: &BorrowedMessage) -> Option<SourceSystem> {
    match message
        .headers()
        .into_iter()
        .flat_map(|headers| headers.iter())
        .find(|header| header.key == SOURCE_SYSTEM_HEADER)
        .and_then(|header| header.value)
        .map(str::from_utf8)
        .transpose()
    {
        Ok(source_system) => source_system.map(SourceSystem::from),
        Err(error) => {
            error!("invalid source system encoding: {error:#}; ignoring");
            None
        }
    }
}

/// Reads the reserved response headers.
///
/// An unusable header set is counted and dropped, never failed.
/// [`HeaderRejection`](crate::peer::response::headers::HeaderRejection) states
/// why.
fn read_request(message: &BorrowedMessage) -> Option<RequestHeaders> {
    let headers = message.headers()?;
    parse_result_request(headers.iter().map(|header| (header.key, header.value))).unwrap_or_else(
        |rejection| {
            rejection.record();
            None
        },
    )
}

impl ResultRequestReader for IgnoreRequests {
    fn responder(&self) -> Option<&SubsystemName> {
        None
    }
}

impl ResultRequestReader for SubsystemName {
    fn responder(&self) -> Option<&SubsystemName> {
        Some(self)
    }
}

/// Resolves the message timestamp from Kafka metadata.
///
/// Handles different timestamp types and fallback scenarios:
/// - Uses `CreateTime` or `LogAppendTime` if available
/// - Falls back to current time if timestamp is not available
/// - Handles ambiguous timestamps by selecting the earliest
fn resolve_timestamp(message: &BorrowedMessage) -> chrono::DateTime<Utc> {
    match message.timestamp() {
        Timestamp::NotAvailable => Utc::now(),
        Timestamp::CreateTime(millis) | Timestamp::LogAppendTime(millis) => {
            match Utc.timestamp_millis_opt(millis) {
                MappedLocalTime::Single(ts) => ts,
                MappedLocalTime::Ambiguous(earliest, ..) => earliest,
                MappedLocalTime::None => Utc::now(),
            }
        }
    }
}
