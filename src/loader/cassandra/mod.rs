//! The Cassandra tier of the message loader.
//!
//! Every process of a consumer group reads and writes the same rows, so a
//! record that one process cached serves a load on any process, also after a
//! rebalance. The record's coordinates and the codec format are the partition
//! key. Every write carries a TTL, and the tier never deletes a row.

use super::tiered::{Coordinates, RecordTier};
use crate::cassandra::encoding::EncodingError;
use crate::cassandra::errors::CassandraStoreError;
use crate::cassandra::{CassandraStore, TABLE_MESSAGE_CACHE, Ttl};
use crate::cassandra_queries;
use crate::codec::Codec;
use crate::consumer::decode::DecodedRecord;
use crate::error::{ClassifyError, ErrorCategory};
use educe::Educe;
use scylla::value::MaybeUnset;
use std::marker::PhantomData;
use std::sync::Arc;
use thiserror::Error;
use tracing::{debug, instrument};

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
            "SELECT key, timestamp, source_system, payload, request, span \
             FROM $keyspace.{} WHERE topic = ? AND partition = ? AND offset = ? AND format = ?",
            TABLE_MESSAGE_CACHE
        ),
        /// Writes one cached record with a TTL.
        insert: (
            "INSERT INTO $keyspace.{} (topic, partition, offset, key, timestamp, \
             source_system, format, payload, request, span) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) USING TTL ?",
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
    ttl: Ttl,
    codec: PhantomData<fn() -> C>,
}

impl<C: Codec> CassandraTier<C> {
    /// Prepares the tier's statements. Each row lives for `ttl`.
    ///
    /// # Errors
    ///
    /// Returns an error when a statement does not prepare.
    pub(crate) async fn new(store: CassandraStore, ttl: Ttl) -> Result<Self, CassandraStoreError> {
        let queries = MessageCacheQueries::new(store.session(), store.keyspace()).await?;
        Ok(Self {
            ttl,
            store,
            queries: Arc::new(queries),
            codec: PhantomData,
        })
    }

    /// Writes one row as it is.
    ///
    /// Each column is a function of the Kafka record and the codec, so every
    /// write of a row binds the same values. An absent column binds unset: it
    /// writes no tombstone, and no earlier write left a cell in it.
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
                    MaybeUnset::from_option(row.source_system.as_deref()),
                    C::FORMAT_ID,
                    MaybeUnset::from_option(row.payload.as_ref()),
                    MaybeUnset::from_option(row.request.as_ref()),
                    MaybeUnset::from_option(row.span.as_ref()),
                    self.ttl.seconds(),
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

    #[instrument(level = "debug", skip(self), err(level = "debug"))]
    async fn get(
        &self,
        coordinates: Coordinates,
    ) -> Result<Option<DecodedRecord<C::Payload>>, Self::Error> {
        let Some(row) = self.read(coordinates).await? else {
            return Ok(None);
        };
        let row = MessageRow::try_from(row)?;
        Ok(Some(row.decode::<C>(coordinates, self.store.propagator())?))
    }

    #[instrument(level = "debug", skip_all, err(level = "debug"))]
    async fn put(&self, record: &DecodedRecord<C::Payload>) -> Result<bool, Self::Error> {
        let meta = record.meta();
        let Some(row) = MessageRow::encode::<C>(record, self.store.propagator())? else {
            debug!(
                topic = %meta.topic,
                partition = meta.partition,
                offset = meta.offset,
                "Prosody does not cache a message whose encoded payload is larger than \
                 {MAX_PAYLOAD_BYTES} bytes. A load of the message reads Kafka."
            );
            return Ok(false);
        };
        self.write((meta.topic, meta.partition, meta.offset), &row)
            .await?;
        Ok(true)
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

    /// The payload does not encode or decode with its cell encoding.
    #[error(transparent)]
    Encoding(#[from] EncodingError),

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
            Self::Encode(_) | Self::Payload(_) | Self::Request => ErrorCategory::Permanent,
        }
    }
}
