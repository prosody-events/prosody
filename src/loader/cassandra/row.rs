//! The stored form of one cached record.

use crate::cassandra::encoding::{
    Encoding, EncodingError, decode_payload, encode_payload, select_encoding,
};
use crate::codec::{Codec, SerializeBufGuard};
use crate::consumer::decode::DecodedRecord;
use crate::consumer::message::ConsumerMessageValue;
use crate::loader::cassandra::CassandraTierError;
use crate::loader::tiered::Coordinates;
use crate::peer::response::headers::StoredRequest;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use opentelemetry::propagation::{TextMapCompositePropagator, TextMapPropagator};
use std::collections::HashMap;
use std::sync::Arc;

/// The columns of one row as a read returns them. The encoding is the raw
/// `i16`, so the conversion to [`MessageRow`] classifies an unknown value as
/// `Permanent`, not `Terminal`. A write binds [`MessageRow`], whose
/// [`Encoding`] has only a serialize impl, so the two directions keep two
/// shapes.
pub(crate) type StoredRow = (
    String,
    DateTime<Utc>,
    Option<String>,
    Option<(i16, Bytes)>,
    Option<StoredRequest>,
    Option<HashMap<String, String>>,
    Option<String>,
);

/// One cached record as the durable tier stores it.
///
/// The coordinates and the codec format are the row's key, so the row omits
/// them. The payload holds the codec bytes in the keyed-state cell encoding,
/// with the [`Encoding`] in the same column, so a payload always has its
/// encoding. A `None` payload marks an excise record. A `None` request marks
/// a record without a request, and a `None` record id a record without an
/// identity header.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct MessageRow {
    pub(crate) key: String,
    pub(crate) timestamp: DateTime<Utc>,
    pub(crate) source_system: Option<String>,
    pub(crate) payload: Option<(Encoding, Bytes)>,
    pub(crate) request: Option<StoredRequest>,
    pub(crate) span: Option<HashMap<String, String>>,
    pub(crate) record_id: Option<String>,
}

impl MessageRow {
    /// Encodes `record` with codec `C`, then with the cell encoding.
    ///
    /// # Errors
    ///
    /// Returns [`CassandraTierError::Codec`] when the payload does not encode.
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
                .map_err(CassandraTierError::Codec)?;
            Bytes::copy_from_slice(&buffer)
        };
        let encoding = select_encoding(raw.len());
        let payload = encode_payload(&raw, encoding)?;
        Ok(Self::of(value, propagator, Some((encoding, payload))))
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
                    .map_err(CassandraTierError::Codec)?;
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
            request: self
                .request
                .map(|request| request.to_headers().ok_or(CassandraTierError::Request))
                .transpose()?,
            parent_context: propagator.extract(&self.span.unwrap_or_default()),
            source_system: self.source_system.as_deref().map(Into::into),
            record_id: self.record_id.as_deref().map(Into::into),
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
            record_id: value.record_id.as_ref().map(|id| id.as_str().to_owned()),
        }
    }
}

impl TryFrom<StoredRow> for MessageRow {
    type Error = EncodingError;

    fn try_from(
        (key, timestamp, source_system, payload, request, span, record_id): StoredRow,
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
            record_id,
        })
    }
}
