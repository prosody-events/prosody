//! Message loaders for exact Kafka coordinates.
//!
//! This module provides abstractions for loading messages by their exact offset
//! coordinates. Deferral and keyed state share the same loader.
//!
//! # Implementations
//!
//! - **[`KafkaLoader`]**: Production loader. It reads a record through a memory
//!   tier, a Cassandra tier, and then Kafka, which is the source of truth.
//! - **[`MemoryLoader`]**: Loads messages from an in-memory map.
//!
//! # Architecture
//!
//! The [`MessageLoader`] trait provides a common interface for different
//! loading implementations. Each loader returns a [`ConsumerRecord`] with
//! appropriate backpressure (via semaphore permits) and tracing context.
//!
//! Error types implement [`ClassifyError`] so each caller can apply its retry
//! policy.

use crate::consumer::decode::{DecodedRecord, RecordMeta};
use crate::consumer::message::ConsumerRecord;
use crate::error::ClassifyError;
use crate::otel::SpanRelation;
use crate::{Offset, Partition, Topic, related_span};
use std::error::Error as StdError;
use std::future::{Future, ready};
use std::sync::Arc;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError};
use tracing::Span;

mod cassandra;
mod kafka;
mod memory;
mod tiered;

pub(crate) use kafka::{KafkaFetcher, KafkaProof, Outcome, OutcomeError, RawRecord, Targets};
pub use kafka::{
    KafkaLoader, KafkaLoaderConfigError, KafkaLoaderConfiguration, KafkaLoaderError,
    LoaderConfiguration,
};
#[cfg(test)]
pub(crate) use kafka::{Reason, Replay};
pub use memory::{MemoryLoader, MemoryLoaderError};

#[derive(Clone, Copy)]
enum PermitMode {
    Wait,
    Available,
}

impl PermitMode {
    /// Takes a permit of `semaphore`: waits for one, or fails when none is
    /// free.
    async fn acquire(
        self,
        semaphore: &Arc<Semaphore>,
    ) -> Result<OwnedSemaphorePermit, TryAcquireError> {
        let semaphore = Arc::clone(semaphore);
        match self {
            // A loader's semaphore never closes.
            Self::Wait => semaphore
                .acquire_owned()
                .await
                .map_err(|_| TryAcquireError::Closed),
            Self::Available => semaphore.try_acquire_owned(),
        }
    }
}

/// Loads messages by their exact offset coordinates.
///
/// This trait abstracts message loading to enable different implementations:
/// - [`KafkaLoader`] for production (loads through its cache tiers from Kafka)
/// - [`MemoryLoader`] (loads from an in-memory map)
///
/// Deferral and keyed state share this interface.
pub trait MessageLoader: Send + Sync + Clone {
    /// The payload type of messages returned by this loader.
    type Payload: Send + Sync + 'static;

    /// Error type for load operations.
    ///
    /// Classifies permanent data loss separately from transient failures.
    type Error: StdError + ClassifyError + Send + Sync + 'static;

    /// Loads a specific message from storage by its exact coordinates.
    ///
    /// Returns a [`ConsumerRecord`] ready for processing, with appropriate
    /// permit and span context.
    ///
    /// # Errors
    ///
    /// Returns an error if the message cannot be loaded (deleted, network
    /// failure, etc.)
    fn load_message(
        &self,
        topic: Topic,
        partition: Partition,
        offset: Offset,
    ) -> impl Future<Output = Result<ConsumerRecord<Self::Payload>, Self::Error>> + Send;

    /// Loads a message without waiting for loader capacity.
    ///
    /// Returns a transient error when every permit is held.
    fn try_load_message(
        &self,
        topic: Topic,
        partition: Partition,
        offset: Offset,
    ) -> impl Future<Output = Result<ConsumerRecord<Self::Payload>, Self::Error>> + Send;

    /// Warms the memory cache if a permit is available. The caller can
    /// cancel this hint at any time. A later load still checks the record.
    fn prefetch(
        &self,
        _topic: Topic,
        _partition: Partition,
        _offset: Offset,
    ) -> impl Future<Output = ()> + Send {
        ready(())
    }

    /// Writes a record through every cache tier, so that a later load of its
    /// coordinates does not need the source of truth.
    ///
    /// The write never fails the caller. A tier that fails the write logs it,
    /// and a later load then reads the next tier.
    fn cache_record(&self, record: DecodedRecord<Self::Payload>)
    -> impl Future<Output = ()> + Send;
}

/// Starts the "load" span of a loaded record and relates it to the producer's
/// trace context. `tier` names the tier that answered the load.
///
/// Each load builds its own span, so a span never outlives its load.
fn load_span(meta: RecordMeta<'_>, tier: &'static str, relation: SpanRelation) -> Span {
    related_span!(
        relation,
        meta.parent_context.clone(),
        "load",
        messaging.system = "kafka",
        partition = meta.partition,
        offset = meta.offset,
        topic = %meta.topic,
        key = %meta.key,
        tier = tier,
    )
}
