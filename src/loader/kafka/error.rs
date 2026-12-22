use std::io;
use std::sync::Arc;

use rdkafka::error::KafkaError;
use thiserror::Error;
use tokio::sync::TryAcquireError;

use crate::cassandra::TtlError;
use crate::cassandra::errors::CassandraStoreError;
use crate::error::{ClassifyError, ErrorCategory};
use crate::{KafkaClusterError, Offset, Partition, Topic};

/// Errors that can occur during Kafka message loading.
#[derive(Clone, Debug, Error)]
pub enum KafkaLoaderError {
    /// The Kafka cluster conflicts with the storage backend.
    #[error(transparent)]
    KafkaCluster(#[from] KafkaClusterError),

    /// Failed to decode the message payload.
    #[error("Failed to decode message {0}/{1}:{2}")]
    DecodeError(Topic, Partition, Offset),

    /// The poll thread ended before it answered the load. The next load
    /// starts a new thread.
    #[error("the poll thread of the Kafka loader ended before it answered the load")]
    Closed,

    /// Every loader permit is held.
    #[error("Loader capacity is exhausted")]
    CapacityExhausted,

    /// The requested offset holds no readable record. Retention, compaction,
    /// or a transaction gap removed it.
    ///
    /// `next_offset` is the offset of the first message the broker delivered
    /// after seeking to `requested_offset`:
    ///
    /// - **Truncation** (retention/`delete_records`): the broker auto-resets to
    ///   the Log Start Offset (LSO), so `next_offset` equals the LSO.
    /// - **Compaction hole**: the broker skips the missing key and delivers the
    ///   next surviving message, so `next_offset` is that message's offset. The
    ///   LSO is unchanged and may be much lower.
    /// - **Transaction gap**: the offset holds an aborted record or a
    ///   transaction marker. The broker delivers the next readable message, so
    ///   `next_offset` is that message's offset.
    ///
    /// In each case `next_offset` is the lowest offset that can currently be
    /// read from this partition at or after `requested_offset`.
    #[error(
        "Offset {requested_offset} of partition {topic}/{partition} holds no readable record \
         (next offset: {next_offset}). Retention, compaction, or a transaction gap caused this."
    )]
    OffsetDeleted {
        /// The topic containing the deleted offset.
        topic: Topic,
        /// The partition containing the deleted offset.
        partition: Partition,
        /// The offset that was requested but no longer exists.
        requested_offset: Offset,
        /// The offset of the first message the broker delivered after seeking
        /// to `requested_offset`. For truncation this equals the partition LSO.
        /// For a compaction hole or a transaction gap, it is the next readable
        /// message after the gap.
        next_offset: Offset,
    },

    /// Failed to create the Kafka consumer.
    #[error("Failed to create Kafka consumer: {0:#}")]
    ConsumerCreation(KafkaError),

    /// A Kafka operation error occurred.
    #[error("Kafka error: {0:#}")]
    Kafka(KafkaError),

    /// Failed to retrieve the hostname for the consumer client ID.
    #[error("failed to get hostname: {0:#}")]
    Hostname(Arc<whoami::Error>),

    /// Failed to start the poll thread.
    #[error("failed to start the poll thread of the Kafka loader: {0:#}")]
    Thread(Arc<io::Error>),

    /// The Cassandra tier did not prepare its statements.
    #[error("failed to prepare the Cassandra message cache: {0:#}")]
    Cache(Arc<CassandraStoreError>),

    /// The Cassandra TTL is outside the range that
    /// [`Ttl`](crate::cassandra::Ttl) accepts.
    #[error("invalid Cassandra TTL for the message cache: {0:#}")]
    Ttl(#[from] TtlError),
}

impl From<CassandraStoreError> for KafkaLoaderError {
    fn from(error: CassandraStoreError) -> Self {
        Self::Cache(Arc::new(error))
    }
}

impl From<TryAcquireError> for KafkaLoaderError {
    fn from(error: TryAcquireError) -> Self {
        match error {
            TryAcquireError::Closed => Self::Closed,
            TryAcquireError::NoPermits => Self::CapacityExhausted,
        }
    }
}

impl ClassifyError for KafkaLoaderError {
    fn classify_error(&self) -> ErrorCategory {
        match self {
            // Terminal errors - system cannot operate
            Self::KafkaCluster(_) | Self::Hostname(_) | Self::Ttl(_) => ErrorCategory::Terminal,

            // The next load starts a new poll thread.
            Self::ConsumerCreation(_)
            | Self::Thread(_)
            | Self::Closed
            | Self::CapacityExhausted => ErrorCategory::Transient,

            // Classify Kafka operation errors using shared implementation
            Self::Kafka(kafka_error) => kafka_error.classify_error(),
            Self::Cache(error) => error.classify_error(),

            // Permanent errors - data issues that won't resolve
            Self::DecodeError(..) | Self::OffsetDeleted { .. } => ErrorCategory::Permanent,
        }
    }
}
