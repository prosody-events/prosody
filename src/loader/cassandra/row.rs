//! The stored form of one cached record.

use crate::codec::{Codec, SerializeBufGuard};
use crate::consumer::decode::DecodedRecord;
use crate::consumer::message::ConsumerMessageValue;
use crate::error::{ClassifyError, ErrorCategory};
use crate::loader::tiered::Coordinates;
use crate::peer::response::RequestId;
use crate::peer::response::headers::{RequestDeadline, RequestHeaders, ResultRequest};
use crate::peer::router::PeerId;
use crate::subsystem::SubsystemName;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use opentelemetry::propagation::{TextMapCompositePropagator, TextMapPropagator};
use scylla::DeserializeRow;
use std::collections::HashMap;
use std::error::Error as StdError;
use std::sync::Arc;
use thiserror::Error;
use uuid::Uuid;

/// One cached record as the durable tier stores it.
///
/// The coordinates are the row's key, so the row omits them. A `None` payload
/// marks an excise record. A `None` awaited list marks a record without a
/// request. The payload holds the bytes that the codec named by `format`
/// writes, so a reader with another codec treats the row as a miss.
///
/// The row owns its fields, so one type serves the read and the write. A
/// write therefore allocates the row once. Only a deferral, a message cell
/// write, or a Kafka load writes a row.
#[derive(Clone, Debug, DeserializeRow, PartialEq)]
pub(crate) struct MessageRow {
    pub(crate) key: String,
    pub(crate) timestamp: DateTime<Utc>,
    pub(crate) source_system: Option<String>,
    pub(crate) format: String,
    pub(crate) payload: Option<Bytes>,
    pub(crate) awaited: Option<Vec<String>>,
    pub(crate) request_id: Option<Uuid>,
    pub(crate) request_peer: Option<Uuid>,
    pub(crate) request_deadline: Option<i64>,
    pub(crate) span: Option<HashMap<String, String>>,
}

impl MessageRow {
    /// Encodes `record` with codec `C`. Returns `Ok(None)` when the encoded
    /// payload is larger than `max_bytes`.
    ///
    /// # Errors
    ///
    /// Returns the codec's error when the payload does not encode.
    pub(crate) fn encode<C: Codec>(
        record: &DecodedRecord<C::Payload>,
        propagator: &TextMapCompositePropagator,
        max_bytes: usize,
    ) -> Result<Option<Self>, C::Error> {
        match record {
            DecodedRecord::Message(value) => {
                let mut buffer = SerializeBufGuard::acquire();
                C::with_cached_local(|codec| codec.serialize_ref(&value.payload, &mut buffer))?;
                if buffer.len() > max_bytes {
                    return Ok(None);
                }
                // The driver needs owned bytes, so the payload is copied once.
                let payload = Bytes::copy_from_slice(&buffer);
                Ok(Some(Self::of::<C, _>(value, propagator, Some(payload))))
            }
            DecodedRecord::Excise(value) => Ok(Some(Self::of::<C, _>(value, propagator, None))),
        }
    }

    /// Decodes the row stored at `coordinates` with codec `C`. Returns
    /// `Ok(None)` for a row that another codec wrote.
    ///
    /// # Errors
    ///
    /// Returns [`RowError`] when the payload or the request does not decode.
    pub(crate) fn decode<C: Codec>(
        mut self,
        coordinates: Coordinates,
        propagator: &TextMapCompositePropagator,
    ) -> Result<Option<DecodedRecord<C::Payload>>, RowError<C::Error>> {
        if self.format != C::FORMAT_ID {
            return Ok(None);
        }

        Ok(Some(match self.payload.take() {
            Some(bytes) => {
                let payload = C::with_cached_local(|codec| codec.deserialize_bytes(bytes))
                    .map_err(RowError::Payload)?;
                DecodedRecord::Message(Arc::new(self.value(coordinates, propagator, payload)?))
            }
            None => DecodedRecord::Excise(Arc::new(self.value(coordinates, propagator, ())?)),
        }))
    }

    /// Builds the record value at `coordinates` with a decoded `payload`.
    fn value<P>(
        self,
        (topic, partition, offset): Coordinates,
        propagator: &TextMapCompositePropagator,
        payload: P,
    ) -> Result<ConsumerMessageValue<P>, InvalidRequest> {
        Ok(ConsumerMessageValue {
            request: self.request()?,
            parent_context: propagator.extract(&self.span.unwrap_or_default()),
            source_system: self.source_system.as_deref().map(Into::into),
            topic,
            partition,
            offset,
            key: Arc::from(self.key),
            timestamp: self.timestamp,
            payload,
        })
    }

    /// Builds the row of `value`, with `payload` already encoded.
    fn of<C: Codec, P>(
        value: &ConsumerMessageValue<P>,
        propagator: &TextMapCompositePropagator,
        payload: Option<Bytes>,
    ) -> Self {
        let mut span = HashMap::with_capacity(2);
        propagator.inject_context(&value.parent_context, &mut span);
        let request = value.request.as_ref();
        let result = request.map(RequestHeaders::request);

        Self {
            key: value.key.to_string(),
            timestamp: value.timestamp,
            source_system: value.source_system.as_ref().map(ToString::to_string),
            format: C::FORMAT_ID.to_owned(),
            payload,
            awaited: request.map(|request| {
                request
                    .awaited()
                    .iter()
                    .map(|name| name.as_str().to_owned())
                    .collect()
            }),
            request_id: result.map(|result| Uuid::from_bytes(result.id().into_bytes())),
            request_peer: result.map(|result| Uuid::from_bytes(result.peer().into_bytes())),
            // Cassandra has no unsigned integer, so the column holds the bits
            // of the `u64` deadline.
            request_deadline: result.map(|result| result.deadline().unix_micros().cast_signed()),
            span: (!span.is_empty()).then_some(span),
        }
    }

    /// Decodes the request columns. All four are present, or all are absent.
    fn request(&self) -> Result<Option<RequestHeaders>, InvalidRequest> {
        let (Some(awaited), Some(id), Some(peer), Some(deadline)) = (
            &self.awaited,
            self.request_id,
            self.request_peer,
            self.request_deadline,
        ) else {
            return if self.awaited.is_none()
                && self.request_id.is_none()
                && self.request_peer.is_none()
                && self.request_deadline.is_none()
            {
                Ok(None)
            } else {
                Err(InvalidRequest)
            };
        };

        let awaited = awaited
            .iter()
            .map(SubsystemName::try_new)
            .collect::<Result<_, _>>()
            .map_err(|_| InvalidRequest)?;
        let request = ResultRequest::new(
            RequestId::from_bytes(id.into_bytes()),
            PeerId::from_bytes(peer.into_bytes()),
            RequestDeadline::from_unix_micros(deadline.cast_unsigned()),
        );
        RequestHeaders::new(request, awaited)
            .map(Some)
            .ok_or(InvalidRequest)
    }
}

/// A stored row that does not decode.
#[derive(Debug, Error)]
pub enum RowError<E: StdError + 'static> {
    /// The payload does not decode with the row's codec.
    #[error("the cached payload does not decode: {0:#}")]
    Payload(#[source] E),

    /// The request columns do not form a valid request.
    #[error(transparent)]
    Request(#[from] InvalidRequest),
}

/// The request columns of a row do not form a valid request.
#[derive(Clone, Copy, Debug, Error)]
#[error("the cached request columns do not form a valid request")]
pub struct InvalidRequest;

impl<E: StdError + 'static> ClassifyError for RowError<E> {
    fn classify_error(&self) -> ErrorCategory {
        ErrorCategory::Permanent
    }
}
