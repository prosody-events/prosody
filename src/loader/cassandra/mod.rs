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
use crate::error::{ClassifyError, ErrorCategory, log_at};
use educe::Educe;
use scylla::value::MaybeUnset;
use std::marker::PhantomData;
use std::sync::Arc;
use thiserror::Error;
use tracing::{Level, instrument};

pub(crate) mod row;

#[cfg(test)]
mod tests;

use row::{MessageRow, NO_RECORD_ID, StoredRow};

cassandra_queries! {
    /// Prepared statements for the message cache table.
    pub struct MessageCacheQueries {
        /// Reads one cached record.
        select: (
            "SELECT key, timestamp, source_system, payload, request, span, record_id \
             FROM $keyspace.{} WHERE topic = ? AND partition = ? AND offset = ? AND format = ?",
            TABLE_MESSAGE_CACHE
        ),
        /// Writes one cached record with a TTL.
        insert: (
            "INSERT INTO $keyspace.{} (topic, partition, offset, key, timestamp, \
             source_system, format, payload, request, span, record_id) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) USING TTL ?",
            TABLE_MESSAGE_CACHE
        ),
    }
}

/// The durable tier of [`KafkaLoader`](crate::loader::KafkaLoader): a shared
/// Cassandra table of cached records, encoded with codec `C`.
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

    /// Writes the row of `record`. An absent column binds unset, except
    /// `record_id`, which always has a value.
    async fn write(
        &self,
        record: &DecodedRecord<C::Payload>,
    ) -> Result<(), CassandraTierError<C::Error>> {
        let meta = record.meta();
        let row = MessageRow::encode::<C>(record, self.store.propagator())?;
        self.store
            .session()
            .execute_unpaged(
                &self.queries.insert,
                (
                    meta.topic.as_ref(),
                    meta.partition,
                    meta.offset,
                    &row.key,
                    row.timestamp,
                    MaybeUnset::from_option(row.source_system.as_deref()),
                    C::FORMAT_ID,
                    MaybeUnset::from_option(row.payload.as_ref()),
                    MaybeUnset::from_option(row.request.as_ref()),
                    MaybeUnset::from_option(row.span.as_ref()),
                    row.record_id.as_deref().unwrap_or(NO_RECORD_ID),
                    self.ttl.seconds(),
                ),
            )
            .await
            .map_err(CassandraStoreError::from)?;
        Ok(())
    }

    /// Reads the row at `coordinates` as it is.
    async fn read_row(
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

    /// Reads and decodes the record at `coordinates`. A row whose identity
    /// header is unknown reads as `None`, so the load reads Kafka.
    async fn read(
        &self,
        coordinates: Coordinates,
    ) -> Result<Option<DecodedRecord<C::Payload>>, CassandraTierError<C::Error>> {
        let Some(row) = self.read_row(coordinates).await? else {
            return Ok(None);
        };
        let Some(row) = MessageRow::stored(row)? else {
            return Ok(None);
        };
        Ok(Some(row.decode::<C>(coordinates, self.store.propagator())?))
    }
}

impl<C: Codec> RecordTier<C::Payload> for CassandraTier<C> {
    #[instrument(level = "debug", skip(self))]
    async fn get(&self, coordinates: Coordinates) -> Option<DecodedRecord<C::Payload>> {
        self.read(coordinates).await.unwrap_or_else(|error| {
            let (topic, partition, offset) = coordinates;
            log_at!(
                level(&error),
                topic = %topic,
                partition = partition,
                offset = offset,
                "Prosody cannot read a cached message: {error:#}. Prosody treats this read as a \
                 cache miss. Check Cassandra if the error continues."
            );
            None
        })
    }

    #[instrument(level = "debug", skip_all)]
    async fn put(&self, record: &DecodedRecord<C::Payload>) {
        if let Err(error) = self.write(record).await {
            let meta = record.meta();
            log_at!(
                level(&error),
                topic = %meta.topic,
                partition = meta.partition,
                offset = meta.offset,
                "Prosody cannot cache a message: {error:#}. A later load of the message reads \
                 Kafka instead."
            );
        }
    }
}

/// The level of a tier failure log. A terminal failure happens at shutdown,
/// where it is routine.
fn level<E>(error: &CassandraTierError<E>) -> Level {
    match error.classify_error() {
        ErrorCategory::Terminal => Level::DEBUG,
        ErrorCategory::Transient | ErrorCategory::Permanent => Level::WARN,
    }
}

/// A Cassandra tier operation that failed.
#[derive(Debug, Error)]
pub(crate) enum CassandraTierError<E> {
    /// The Cassandra statement failed.
    #[error(transparent)]
    Store(#[from] CassandraStoreError),

    /// The payload does not encode or decode with codec `C`.
    #[error("the payload does not encode or decode: {0:#}")]
    Codec(#[source] E),

    /// The payload does not encode or decode with its cell encoding.
    #[error(transparent)]
    Encoding(#[from] EncodingError),

    /// The cached request does not form a valid request.
    #[error("the cached request does not form a valid request")]
    Request,
}

impl<E> ClassifyError for CassandraTierError<E> {
    fn classify_error(&self) -> ErrorCategory {
        match self {
            Self::Store(error) => error.classify_error(),
            Self::Encoding(error) => error.classify_error(),
            Self::Codec(_) | Self::Request => ErrorCategory::Permanent,
        }
    }
}
