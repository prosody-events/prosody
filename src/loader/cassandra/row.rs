//! The stored form of one cached record.

use crate::cassandra::encoding::{EncodedBlob, Encoding, decode_payload, encode};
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
use std::collections::HashMap;
use std::sync::Arc;
use uuid::Uuid;

/// The largest encoded payload that the tier writes. Cassandra rejects a
/// mutation over half its commit log segment, which is 16 MiB by default. This
/// limit also fits a segment of half the default size, with room for the other
/// columns.
pub(crate) const MAX_PAYLOAD_BYTES: usize = 4 << 20;

/// The stored form of a [`RequestHeaders`]: the awaited names, the request
/// id, the peer id, and the deadline. Cassandra has no unsigned integer, so
/// the deadline holds the bits of the `u64`.
pub(crate) type RequestColumn = (Vec<String>, Uuid, Uuid, i64);

/// The columns that the select reads. [`MessageRow::stored`] checks the raw
/// encoding and pairs it with the payload.
pub(crate) type StoredRow = (
    String,
    DateTime<Utc>,
    Option<String>,
    Option<Bytes>,
    Option<i16>,
    Option<RequestColumn>,
    Option<HashMap<String, String>>,
);

/// One cached record as the durable tier stores it.
///
/// The coordinates and the codec format are the row's key, so the row omits
/// them. The payload holds the codec bytes in the keyed-state cell encoding.
/// A `None` payload marks an excise record. A `None` request marks a record
/// without a request.
///
/// The row owns its fields, so one type serves the read and the write. A
/// write therefore allocates the row once. Only a deferral, a message cell
/// write, or a Kafka load writes a row.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct MessageRow {
    pub(crate) key: String,
    pub(crate) timestamp: DateTime<Utc>,
    pub(crate) source_system: Option<String>,
    pub(crate) payload: Option<EncodedBlob>,
    pub(crate) request: Option<RequestColumn>,
    pub(crate) span: Option<HashMap<String, String>>,
}

impl MessageRow {
    /// Encodes `record` with codec `C`, then with the cell encoding.
    ///
    /// # Errors
    ///
    /// Returns [`CassandraTierError::Encode`] when the payload does not encode,
    /// and [`CassandraTierError::Oversize`] when the encoded payload is larger
    /// than [`MAX_PAYLOAD_BYTES`].
    pub(crate) fn encode<C: Codec>(
        record: &DecodedRecord<C::Payload>,
        propagator: &TextMapCompositePropagator,
    ) -> Result<Self, CassandraTierError<C::Error>> {
        let value = match record {
            DecodedRecord::Message(value) => value,
            DecodedRecord::Excise(value) => return Ok(Self::of(value, propagator, None)),
        };

        // The copy returns the pooled buffer to this thread, so the encoder
        // reuses it as its Zstd scratch.
        let raw = {
            let mut buffer = SerializeBufGuard::acquire();
            C::with_cached_local(|codec| codec.serialize_ref(&value.payload, &mut buffer))
                .map_err(CassandraTierError::Encode)?;
            Bytes::copy_from_slice(&buffer)
        };
        let payload = encode(&raw)?;
        let size = payload.as_ref().len();
        if size > MAX_PAYLOAD_BYTES {
            return Err(CassandraTierError::Oversize(size));
        }
        Ok(Self::of(value, propagator, Some(payload)))
    }

    /// Builds the row from the columns that the select read.
    ///
    /// # Errors
    ///
    /// Returns [`CassandraTierError::Unencoded`] when a payload has no
    /// encoding, and [`CassandraTierError::Encoding`] when its encoding is
    /// unknown.
    pub(crate) fn stored<E>(
        (key, timestamp, source_system, payload, encoding, request, span): StoredRow,
    ) -> Result<Self, CassandraTierError<E>> {
        let payload = match (payload, encoding) {
            (None, _) => None,
            (Some(bytes), Some(encoding)) => {
                Some(EncodedBlob::new(bytes, Encoding::try_from(encoding)?))
            }
            (Some(_), None) => return Err(CassandraTierError::Unencoded),
        };
        Ok(Self {
            key,
            timestamp,
            source_system,
            payload,
            request,
            span,
        })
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
            Some(blob) => {
                let bytes = decode_payload(blob.as_ref(), blob.encoding())?;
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
        payload: Option<EncodedBlob>,
    ) -> Self {
        let mut span = HashMap::with_capacity(2);
        propagator.inject_context(&value.parent_context, &mut span);

        Self {
            key: value.key.to_string(),
            timestamp: value.timestamp,
            source_system: value.source_system.as_ref().map(ToString::to_string),
            payload,
            request: value.request.as_ref().map(|headers| {
                let request = headers.request();
                (
                    headers
                        .awaited()
                        .iter()
                        .map(|name| name.as_str().to_owned())
                        .collect(),
                    Uuid::from_bytes(request.id().into_bytes()),
                    Uuid::from_bytes(request.peer().into_bytes()),
                    request.deadline().unix_micros().cast_signed(),
                )
            }),
            span: (!span.is_empty()).then_some(span),
        }
    }

    /// Decodes the request column.
    fn request<E>(&self) -> Result<Option<RequestHeaders>, CassandraTierError<E>> {
        let Some((awaited, id, peer, deadline)) = &self.request else {
            return Ok(None);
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
