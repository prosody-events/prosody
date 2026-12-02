//! The Cassandra tier of the message loader.
//!
//! Every process of a consumer group reads and writes the same rows, so a
//! record that one process cached serves a load on any process, also after a
//! rebalance. Each row is one partition keyed by the record's coordinates.
//! Every write carries a TTL, and the tier never deletes a row.

use super::tiered::{Coordinates, RecordTier, TierWrite};
use crate::cassandra::errors::CassandraStoreError;
use crate::cassandra::{CassandraStore, TABLE_MESSAGE_CACHE, bind_ttl};
use crate::cassandra_queries;
use crate::codec::Codec;
use crate::consumer::decode::DecodedRecord;
use crate::error::{ClassifyError, ErrorCategory};
use crate::timers::duration::CompactDuration;
use std::error::Error as StdError;
use std::marker::PhantomData;
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;
use tracing::instrument;

pub(crate) mod row;

#[cfg(test)]
mod tests;

use row::MessageRow;
pub use row::RowError;

cassandra_queries! {
    /// Prepared statements for the message cache table.
    ///
    /// Each statement addresses one single-row partition. The session's
    /// monotonic generator stamps every write, and no statement deletes.
    pub struct MessageCacheQueries {
        /// Reads one cached record.
        select: (
            "SELECT key, timestamp, source_system, format, payload, awaited, request_id, \
             request_peer, request_deadline, span FROM $keyspace.{} \
             WHERE topic = ? AND partition = ? AND offset = ?",
            TABLE_MESSAGE_CACHE
        ),
        /// Writes one cached record with a TTL.
        insert: (
            "INSERT INTO $keyspace.{} (topic, partition, offset, key, timestamp, \
             source_system, format, payload, awaited, request_id, request_peer, \
             request_deadline, span) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) \
             USING TTL ?",
            TABLE_MESSAGE_CACHE
        ),
    }
}

/// The durable tier of [`KafkaLoader`](crate::loader::KafkaLoader): a shared
/// Cassandra table of cached records, encoded with codec `C`.
pub struct CassandraTier<C> {
    store: CassandraStore,
    queries: Arc<MessageCacheQueries>,
    ttl: i32,
    max_bytes: usize,
    codec: PhantomData<fn() -> C>,
}

impl<C> Clone for CassandraTier<C> {
    fn clone(&self) -> Self {
        Self {
            store: self.store.clone(),
            queries: Arc::clone(&self.queries),
            ttl: self.ttl,
            max_bytes: self.max_bytes,
            codec: PhantomData,
        }
    }
}

impl<C: Codec> CassandraTier<C> {
    /// Prepares the tier's statements. Each row lives for `ttl`, and the tier
    /// skips a payload larger than `max_bytes`.
    ///
    /// # Errors
    ///
    /// Returns an error when `ttl` does not convert or a statement does not
    /// prepare.
    pub(crate) async fn new(
        store: CassandraStore,
        ttl: Duration,
        max_bytes: usize,
    ) -> Result<Self, CassandraStoreError> {
        let queries = MessageCacheQueries::new(store.session(), store.keyspace()).await?;
        Ok(Self {
            ttl: bind_ttl(Some(CompactDuration::try_from(ttl)?)),
            store,
            queries: Arc::new(queries),
            max_bytes,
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
                    &row.format,
                    &row.payload,
                    &row.awaited,
                    row.request_id,
                    row.request_peer,
                    row.request_deadline,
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
    ) -> Result<Option<MessageRow>, CassandraStoreError> {
        Ok(self
            .store
            .session()
            .execute_unpaged(&self.queries.select, (topic.as_ref(), partition, offset))
            .await?
            .into_rows_result()?
            .maybe_first_row::<MessageRow>()?)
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
        Ok(row.decode::<C>(coordinates, self.store.propagator())?)
    }

    #[instrument(level = "debug", skip_all, err(level = "warn"))]
    async fn put(&self, record: &DecodedRecord<C::Payload>) -> Result<TierWrite, Self::Error> {
        let meta = record.meta();
        let Some(row) = MessageRow::encode::<C>(record, self.store.propagator(), self.max_bytes)
            .map_err(CassandraTierError::Encode)?
        else {
            return Ok(TierWrite::Oversize);
        };
        self.write((meta.topic, meta.partition, meta.offset), &row)
            .await?;
        Ok(TierWrite::Stored)
    }
}

/// A Cassandra tier operation that failed.
#[derive(Debug, Error)]
pub enum CassandraTierError<E: StdError + 'static> {
    /// The Cassandra statement failed.
    #[error(transparent)]
    Store(#[from] CassandraStoreError),

    /// The payload does not encode.
    #[error("the payload does not encode: {0:#}")]
    Encode(#[source] E),

    /// The stored row does not decode.
    #[error(transparent)]
    Row(#[from] RowError<E>),
}

impl<E: StdError + 'static> ClassifyError for CassandraTierError<E> {
    fn classify_error(&self) -> ErrorCategory {
        match self {
            Self::Store(error) => error.classify_error(),
            Self::Encode(_) => ErrorCategory::Permanent,
            Self::Row(error) => error.classify_error(),
        }
    }
}
