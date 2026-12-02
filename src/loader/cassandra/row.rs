//! The stored form of one cached record.

use crate::codec::{Codec, SerializeBufGuard};
use crate::consumer::decode::DecodedRecord;
use crate::consumer::message::ConsumerMessageValue;
use crate::loader::cassandra::CassandraTierError;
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
use std::sync::Arc;
use uuid::Uuid;

/// One cached record as the durable tier stores it.
///
/// The coordinates and the codec format are the row's key, so the row omits
/// them. A `None` payload marks an excise record. A `None` awaited list marks
/// a record without a request.
///
/// The row owns its fields, so one type serves the read and the write. A
/// write therefore allocates the row once. Only a deferral, a message cell
/// write, or a Kafka load writes a row.
#[derive(Clone, Debug, DeserializeRow, PartialEq)]
pub(crate) struct MessageRow {
    pub(crate) key: String,
    pub(crate) timestamp: DateTime<Utc>,
    pub(crate) source_system: Option<String>,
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
    /// Returns [`CassandraTierError::Encode`] when the payload does not encode.
    pub(crate) fn encode<C: Codec>(
        record: &DecodedRecord<C::Payload>,
        propagator: &TextMapCompositePropagator,
        max_bytes: usize,
    ) -> Result<Option<Self>, CassandraTierError<C::Error>> {
        match record {
            DecodedRecord::Message(value) => {
                let mut buffer = SerializeBufGuard::acquire();
                C::with_cached_local(|codec| codec.serialize_ref(&value.payload, &mut buffer))
                    .map_err(CassandraTierError::Encode)?;
                if buffer.len() > max_bytes {
                    return Ok(None);
                }
                // The driver needs owned bytes, so the payload is copied once.
                let payload = Bytes::copy_from_slice(&buffer);
                Ok(Some(Self::of(value, propagator, Some(payload))))
            }
            DecodedRecord::Excise(value) => Ok(Some(Self::of(value, propagator, None))),
        }
    }

    /// Decodes the row stored at `coordinates` with codec `C`.
    ///
    /// # Errors
    ///
    /// Returns [`CassandraTierError`] when the payload or the request does not
    /// decode.
    pub(crate) fn decode<C: Codec>(
        mut self,
        coordinates: Coordinates,
        propagator: &TextMapCompositePropagator,
    ) -> Result<DecodedRecord<C::Payload>, CassandraTierError<C::Error>> {
        Ok(match self.payload.take() {
            Some(bytes) => {
                let payload = C::with_cached_local(|codec| codec.deserialize_bytes(bytes))
                    .map_err(CassandraTierError::Payload)?;
                DecodedRecord::Message(Arc::new(self.value(coordinates, propagator, payload)?))
            }
            None => DecodedRecord::Excise(Arc::new(self.value(coordinates, propagator, ())?)),
        })
    }

    /// Builds the record value at `coordinates` with a decoded `payload`.
    fn value<P, E>(
        self,
        (topic, partition, offset): Coordinates,
        propagator: &TextMapCompositePropagator,
        payload: P,
    ) -> Result<ConsumerMessageValue<P>, CassandraTierError<E>> {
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
    fn of<P>(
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
    fn request<E>(&self) -> Result<Option<RequestHeaders>, CassandraTierError<E>> {
        let columns = (
            &self.awaited,
            self.request_id,
            self.request_peer,
            self.request_deadline,
        );
        let (awaited, id, peer, deadline) = match columns {
            (None, None, None, None) => return Ok(None),
            (Some(awaited), Some(id), Some(peer), Some(deadline)) => (awaited, id, peer, deadline),
            _ => return Err(CassandraTierError::Request),
        };

        let awaited = awaited
            .iter()
            .map(SubsystemName::try_new)
            .collect::<Result<_, _>>()
            .map_err(|_| CassandraTierError::Request)?;
        let request = ResultRequest::new(
            RequestId::from_bytes(id.into_bytes()),
            PeerId::from_bytes(peer.into_bytes()),
            RequestDeadline::from_unix_micros(deadline.cast_unsigned()),
        );
        RequestHeaders::new(request, awaited)
            .map(Some)
            .ok_or(CassandraTierError::Request)
    }
}
