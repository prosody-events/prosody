//! The stored form of one cached record.

use crate::cassandra::encoding::{
    Encoding, EncodingError, decode_payload, encode_payload, select_encoding,
};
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
use scylla::{DeserializeValue, SerializeValue};
use std::collections::HashMap;
use std::sync::Arc;
use uuid::Uuid;

/// The largest encoded payload that the tier writes. Cassandra rejects a
/// mutation over half its commit log segment, which is 16 MiB by default. This
/// limit also fits a segment of half the default size, with room for the other
/// columns.
pub(crate) const MAX_PAYLOAD_BYTES: usize = 4 << 20;

/// The stored form of a [`RequestHeaders`], as the `result_request` UDT holds
/// it. Cassandra has no unsigned integer, so `deadline` holds the bits of the
/// `u64` Unix microseconds. A read validates it into a [`RequestHeaders`].
#[derive(Clone, Debug, DeserializeValue, PartialEq, SerializeValue)]
pub(crate) struct StoredRequest {
    pub(crate) awaited: Vec<String>,
    pub(crate) id: Uuid,
    pub(crate) peer: Uuid,
    pub(crate) deadline: i64,
}

/// The columns of one row as a read returns them. The encoding is the raw
/// `i16`, so the conversion to [`MessageRow`] classifies an unknown value as
/// `Permanent`, not `Terminal`.
pub(crate) type StoredRow = (
    String,
    DateTime<Utc>,
    Option<String>,
    Option<(i16, Bytes)>,
    Option<StoredRequest>,
    Option<HashMap<String, String>>,
);

/// One cached record as the durable tier stores it.
///
/// The coordinates and the codec format are the row's key, so the row omits
/// them. The payload holds the codec bytes in the keyed-state cell encoding,
/// with the [`Encoding`] in the same column, so a payload always has its
/// encoding. A `None` payload marks an excise record. A `None` request marks
/// a record without a request.
///
/// The row owns its fields. A write allocates the row once, and a read moves
/// the [`StoredRow`] columns into it. Only a deferral, a message cell write,
/// or a Kafka load writes a row.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct MessageRow {
    pub(crate) key: String,
    pub(crate) timestamp: DateTime<Utc>,
    pub(crate) source_system: Option<String>,
    pub(crate) payload: Option<(Encoding, Bytes)>,
    pub(crate) request: Option<StoredRequest>,
    pub(crate) span: Option<HashMap<String, String>>,
}

impl MessageRow {
    /// Encodes `record` with codec `C`, then with the cell encoding. Returns
    /// `None` when the encoded payload is larger than [`MAX_PAYLOAD_BYTES`].
    ///
    /// # Errors
    ///
    /// Returns [`CassandraTierError::Encode`] when the payload does not encode.
    pub(crate) fn encode<C: Codec>(
        record: &DecodedRecord<C::Payload>,
        propagator: &TextMapCompositePropagator,
    ) -> Result<Option<Self>, CassandraTierError<C::Error>> {
        let value = match record {
            DecodedRecord::Message(value) => value,
            DecodedRecord::Excise(value) => return Ok(Some(Self::of(value, propagator, None))),
        };

        // The copy returns the pooled buffer to this thread, so the encoder
        // reuses it as its Zstd scratch.
        let raw = {
            let mut buffer = SerializeBufGuard::acquire();
            C::with_cached_local(|codec| codec.serialize_ref(&value.payload, &mut buffer))
                .map_err(CassandraTierError::Encode)?;
            Bytes::copy_from_slice(&buffer)
        };
        let encoding = select_encoding(raw.len());
        let payload = encode_payload(&raw, encoding)?;
        Ok((payload.len() <= MAX_PAYLOAD_BYTES)
            .then(|| Self::of(value, propagator, Some((encoding, payload)))))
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
            Some((encoding, bytes)) => {
                let bytes = decode_payload(&bytes, encoding)?;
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
        payload: Option<(Encoding, Bytes)>,
    ) -> Self {
        let mut span = HashMap::with_capacity(2);
        propagator.inject_context(&value.parent_context, &mut span);

        Self {
            key: value.key.to_string(),
            timestamp: value.timestamp,
            source_system: value.source_system.as_ref().map(ToString::to_string),
            payload,
            request: value.request.as_ref().map(StoredRequest::from),
            span: (!span.is_empty()).then_some(span),
        }
    }

    /// Decodes the request column.
    fn request<E>(&self) -> Result<Option<RequestHeaders>, CassandraTierError<E>> {
        let Some(StoredRequest {
            awaited,
            id,
            peer,
            deadline,
        }) = &self.request
        else {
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

impl From<&RequestHeaders> for StoredRequest {
    fn from(headers: &RequestHeaders) -> Self {
        let request = headers.request();
        Self {
            awaited: headers
                .awaited()
                .iter()
                .map(|name| name.as_str().to_owned())
                .collect(),
            id: Uuid::from_bytes(request.id().into_bytes()),
            peer: Uuid::from_bytes(request.peer().into_bytes()),
            deadline: request.deadline().unix_micros().cast_signed(),
        }
    }
}

impl TryFrom<StoredRow> for MessageRow {
    type Error = EncodingError;

    fn try_from(
        (key, timestamp, source_system, payload, request, span): StoredRow,
    ) -> Result<Self, EncodingError> {
        let payload = match payload {
            Some((encoding, bytes)) => Some((Encoding::try_from(encoding)?, bytes)),
            None => None,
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
}
