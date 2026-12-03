//! The Cassandra tier of the message loader.
//!
//! Every process of a consumer group reads and writes the same rows, so a
//! record that one process cached serves a load on any process, also after a
//! rebalance. The record's coordinates are the partition key, and the codec
//! format is the clustering key. Every write carries a TTL, and the tier
//! never deletes a row.

use super::tiered::{Coordinates, RecordTier};
use crate::cassandra::encoding::{EncodedBlob, EncodingError};
use crate::cassandra::errors::CassandraStoreError;
use crate::cassandra::{CassandraStore, TABLE_MESSAGE_CACHE, bind_ttl};
use crate::cassandra_queries;
use crate::codec::Codec;
use crate::consumer::decode::DecodedRecord;
use crate::error::{ClassifyError, ErrorCategory};
use crate::timers::duration::CompactDuration;
use educe::Educe;
use std::marker::PhantomData;
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;
use tracing::instrument;

pub(crate) mod row;

#[cfg(test)]
mod tests;

use row::{MAX_PAYLOAD_BYTES, MessageRow, StoredRow};

cassandra_queries! {
    /// Prepared statements for the message cache table.
    ///
    /// Each statement addresses one row. The session's
    /// monotonic generator stamps every write, and no statement deletes.
    pub struct MessageCacheQueries {
        /// Reads one cached record.
        select: (
            "SELECT key, timestamp, source_system, payload, encoding, request, span \
             FROM $keyspace.{} WHERE topic = ? AND partition = ? AND offset = ? AND format = ?",
            TABLE_MESSAGE_CACHE
        ),
        /// Writes one cached record with a TTL.
        insert: (
            "INSERT INTO $keyspace.{} (topic, partition, offset, key, timestamp, \
             source_system, format, payload, encoding, request, span) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) USING TTL ?",
            TABLE_MESSAGE_CACHE
        ),
    }
}

/// The durable tier of [`KafkaLoader`](crate::loader::KafkaLoader): a shared
/// Cassandra table of cached records, encoded with codec `C`. It is public
/// because the public `KafkaLoader` alias names it.
#[derive(Educe)]
#[educe(Clone(bound()))]
pub struct CassandraTier<C> {
    store: CassandraStore,
    queries: Arc<MessageCacheQueries>,
    ttl: i32,
    codec: PhantomData<fn() -> C>,
}

impl<C: Codec> CassandraTier<C> {
    /// Prepares the tier's statements. Each row lives for `ttl`.
    ///
    /// # Errors
    ///
    /// Returns an error when `ttl` does not convert or a statement does not
    /// prepare.
    pub(crate) async fn new(
        store: CassandraStore,
        ttl: Duration,
    ) -> Result<Self, CassandraStoreError> {
        let queries = MessageCacheQueries::new(store.session(), store.keyspace()).await?;
        Ok(Self {
            ttl: bind_ttl(Some(CompactDuration::try_from(ttl)?)),
            store,
            queries: Arc::new(queries),
            codec: PhantomData,
        })
    }

    /// Writes one row as it is.
    async fn write(
        &self,
        (topic, partition, offset): Coordinates,
        row: &MessageRow,
    ) -> Result<(), CassandraStoreError> {
        self.store
            .session()
            .execute_unpaged(
                &self.queries.insert,
                (
                    topic.as_ref(),
                    partition,
                    offset,
                    &row.key,
                    row.timestamp,
                    &row.source_system,
                    C::FORMAT_ID,
                    row.payload.as_ref().map(AsRef::<[u8]>::as_ref),
                    row.payload.as_ref().map(EncodedBlob::encoding),
                    &row.request,
                    &row.span,
                    self.ttl,
                ),
            )
            .await?;
        Ok(())
    }

    /// Reads one row as it is.
    async fn read(
        &self,
        (topic, partition, offset): Coordinates,
    ) -> Result<Option<StoredRow>, CassandraStoreError> {
        Ok(self
            .store
            .session()
            .execute_unpaged(
                &self.queries.select,
                (topic.as_ref(), partition, offset, C::FORMAT_ID),
            )
            .await?
            .into_rows_result()?
            .maybe_first_row::<StoredRow>()?)
    }
}

impl<C: Codec> RecordTier<C::Payload> for CassandraTier<C> {
    type Error = CassandraTierError<C::Error>;

    const NAME: &'static str = "cassandra";

    #[instrument(level = "debug", skip(self), err(level = "warn"))]
    async fn get(
        &self,
        coordinates: Coordinates,
    ) -> Result<Option<DecodedRecord<C::Payload>>, Self::Error> {
        let Some(row) = self.read(coordinates).await? else {
            return Ok(None);
        };
        Ok(Some(
            MessageRow::stored(row)?.decode::<C>(coordinates, self.store.propagator())?,
        ))
    }

    #[instrument(level = "debug", skip_all, err(level = "warn"))]
    async fn put(&self, record: &DecodedRecord<C::Payload>) -> Result<(), Self::Error> {
        let meta = record.meta();
        let row = MessageRow::encode::<C>(record, self.store.propagator())?;
        self.write((meta.topic, meta.partition, meta.offset), &row)
            .await?;
        Ok(())
    }
}

/// A Cassandra tier operation that failed. It is public because it is the
/// public tier's [`RecordTier::Error`].
#[derive(Debug, Error)]
pub enum CassandraTierError<E> {
    /// The Cassandra statement failed.
    #[error(transparent)]
    Store(#[from] CassandraStoreError),

    /// The payload does not encode.
    #[error("the payload does not encode: {0:#}")]
    Encode(#[source] E),

    /// The encoded payload is larger than the tier stores.
    #[error("the encoded payload has {0} bytes, more than the limit of {MAX_PAYLOAD_BYTES}")]
    Oversize(usize),

    /// The payload does not encode or decode with its cell encoding.
    #[error(transparent)]
    Encoding(#[from] EncodingError),

    /// The cached payload has no encoding.
    #[error("the cached payload has no encoding")]
    Unencoded,

    /// The cached payload does not decode.
    #[error("the cached payload does not decode: {0:#}")]
    Payload(#[source] E),

    /// The cached request does not form a valid request.
    #[error("the cached request does not form a valid request")]
    Request,
}

impl<E> ClassifyError for CassandraTierError<E> {
    fn classify_error(&self) -> ErrorCategory {
        match self {
            Self::Store(error) => error.classify_error(),
            Self::Encoding(error) => error.classify_error(),
            Self::Encode(_)
            | Self::Oversize(_)
            | Self::Unencoded
            | Self::Payload(_)
            | Self::Request => ErrorCategory::Permanent,
        }
    }
}
