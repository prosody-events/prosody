//! In-memory [`MessageLoader`] implementation, for tests and the mock-mode
//! consumer only — wherever a [`MessageLoader`] is needed without touching
//! Kafka.
//!
//! [`MemoryLoader`] loads messages by exact offset coordinates. It holds only
//! the records stored through [`MemoryLoader::store_message`] or written
//! through [`MessageLoader::cache_record`].

use super::{MessageLoader, PermitMode, load_span};
use crate::consumer::decode::DecodedRecord;
use crate::consumer::message::{ConsumerMessageValue, ConsumerRecord};
use crate::error::{ClassifyError, ErrorCategory};
use crate::otel::SpanRelation;
use crate::{Key, Offset, Partition, Topic};
use ahash::HashMap;
use chrono::Utc;
use parking_lot::RwLock;
use std::future::Future;
use std::sync::Arc;
use thiserror::Error;
use tokio::sync::{Semaphore, TryAcquireError};
use tracing::Span;
use tracing_opentelemetry::OpenTelemetrySpanExt as _;

/// The record storage map. Each record keeps its producer's trace context, so a
/// reload relates its `load` span to it as the Kafka loader does.
type MessageStorage<P> = HashMap<(Topic, Partition, Offset), DecodedRecord<P>>;

/// In-memory message loader for tests and the mock-mode consumer only.
///
/// Stores records in a shared `HashMap` and loads them by exact offset
/// coordinates. A record must be stored via [`MemoryLoader::store_message`] or
/// [`MessageLoader::cache_record`] before it can be loaded.
///
/// The map has no bound and no eviction by design, because this loader never
/// serves production traffic. An entry stays until [`MemoryLoader::clear`]
/// removes it.
///
/// # Example
///
/// ```
/// use prosody::consumer::message::ConsumerRecord;
/// use prosody::loader::{MemoryLoader, MessageLoader};
/// use serde_json::json;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let topic = "orders".into();
/// let loader = MemoryLoader::new();
/// loader.store_message(topic, 0, 100, "order-123".into(), json!({"value": 42}));
///
/// let record = loader.load_message(topic, 0, 100).await?;
/// assert!(matches!(record, ConsumerRecord::Message(message) if message.offset() == 100));
/// # Ok(())
/// # }
/// ```
pub struct MemoryLoader<P> {
    messages: Arc<RwLock<MessageStorage<P>>>,
    semaphore: Arc<Semaphore>,
    message_spans: SpanRelation,
}

impl<P> Clone for MemoryLoader<P> {
    fn clone(&self) -> Self {
        Self {
            messages: self.messages.clone(),
            semaphore: self.semaphore.clone(),
            message_spans: self.message_spans,
        }
    }
}

impl<P: Send + Sync + 'static> MemoryLoader<P> {
    /// Creates a new in-memory loader with empty storage and the default
    /// `message_spans` relation; see [`Self::with_message_spans`].
    #[must_use]
    pub fn new() -> Self {
        Self::with_message_spans(SpanRelation::default())
    }

    /// Creates a new in-memory loader that relates reload `load` spans to the
    /// storing caller's context per `message_spans`, mirroring the Kafka
    /// loader's configured relation.
    #[must_use]
    pub fn with_message_spans(message_spans: SpanRelation) -> Self {
        Self::with_capacity_and_spans(1000, message_spans)
    }

    #[cfg(test)]
    pub(crate) fn with_capacity(capacity: usize) -> Self {
        Self::with_capacity_and_spans(capacity, SpanRelation::default())
    }

    fn with_capacity_and_spans(capacity: usize, message_spans: SpanRelation) -> Self {
        Self {
            messages: Arc::new(RwLock::new(HashMap::default())),
            semaphore: Arc::new(Semaphore::new(capacity)),
            message_spans,
        }
    }

    /// Stores a message for later loading.
    ///
    /// Messages must be stored before they can be loaded via
    /// [`MessageLoader::load_message`].
    pub fn store_message(
        &self,
        topic: Topic,
        partition: Partition,
        offset: Offset,
        key: Key,
        payload: P,
    ) {
        let record = DecodedRecord::Message(Arc::new(ConsumerMessageValue {
            source_system: None,
            topic,
            partition,
            offset,
            key,
            timestamp: Utc::now(),
            payload,
            // This loader serves messages it was handed, not Kafka records, so
            // there are no headers to read a result request from.
            request: None,
            parent_context: Span::current().context(),
        }));
        self.messages
            .write()
            .insert((topic, partition, offset), record);
    }

    /// Removes a message from storage.
    ///
    /// Used to simulate message deletion or compaction. Subsequent load
    /// attempts will return [`MemoryLoaderError::NotFound`].
    #[cfg(test)]
    pub fn remove_message(&self, topic: Topic, partition: Partition, offset: Offset) {
        self.messages.write().remove(&(topic, partition, offset));
    }

    /// Clears all stored messages.
    pub fn clear(&self) {
        self.messages.write().clear();
    }

    /// Returns the number of stored messages.
    #[must_use]
    pub fn len(&self) -> usize {
        self.messages.read().len()
    }

    /// Returns `true` if no messages are stored.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.messages.read().is_empty()
    }

    async fn load_message_impl(
        &self,
        topic: Topic,
        partition: Partition,
        offset: Offset,
        mode: PermitMode,
    ) -> Result<ConsumerRecord<P>, MemoryLoaderError> {
        let semaphore = self.semaphore.clone();
        let permit = match mode {
            PermitMode::Wait => semaphore
                .acquire_owned()
                .await
                .map_err(|_| MemoryLoaderError::Closed)?,
            PermitMode::Available => {
                semaphore.try_acquire_owned().map_err(|error| match error {
                    TryAcquireError::Closed => MemoryLoaderError::Closed,
                    TryAcquireError::NoPermits => MemoryLoaderError::CapacityExhausted,
                })?
            }
        };
        let record = self
            .messages
            .read()
            .get(&(topic, partition, offset))
            .cloned()
            .ok_or(MemoryLoaderError::NotFound(topic, partition, offset))?;

        // This loader answers no request, as a mock consumer answers none.
        Ok(record.into_record(permit, None, |meta| {
            load_span(meta, "memory", self.message_spans)
        }))
    }
}

impl<P: Send + Sync + 'static> Default for MemoryLoader<P> {
    fn default() -> Self {
        Self::new()
    }
}

impl<P: Send + Sync + 'static> MessageLoader for MemoryLoader<P> {
    type Error = MemoryLoaderError;
    type Payload = P;

    fn load_message(
        &self,
        topic: Topic,
        partition: Partition,
        offset: Offset,
    ) -> impl Future<Output = Result<ConsumerRecord<Self::Payload>, Self::Error>> + Send {
        self.load_message_impl(topic, partition, offset, PermitMode::Wait)
    }

    fn try_load_message(
        &self,
        topic: Topic,
        partition: Partition,
        offset: Offset,
    ) -> impl Future<Output = Result<ConsumerRecord<Self::Payload>, Self::Error>> + Send {
        self.load_message_impl(topic, partition, offset, PermitMode::Available)
    }

    async fn cache_record(&self, record: &ConsumerRecord<Self::Payload>) {
        let record = DecodedRecord::from(record);
        let meta = record.meta();
        let coordinates = (meta.topic, meta.partition, meta.offset);
        self.messages.write().insert(coordinates, record);
    }
}

/// Errors that can occur during in-memory message loading.
#[derive(Clone, Debug, Error)]
pub enum MemoryLoaderError {
    /// The requested message was not found in storage.
    #[error("Message {0}/{1}:{2} not found in memory storage")]
    NotFound(Topic, Partition, Offset),

    /// The permit semaphore of the loader closed. It never closes.
    #[error("the memory loader closed")]
    Closed,

    /// Every loader permit is held.
    #[error("Loader capacity is exhausted")]
    CapacityExhausted,
}

impl ClassifyError for MemoryLoaderError {
    fn classify_error(&self) -> ErrorCategory {
        match self {
            Self::Closed | Self::CapacityExhausted => ErrorCategory::Transient,

            // Permanent - message doesn't exist
            Self::NotFound(..) => ErrorCategory::Permanent,
        }
    }
}

#[cfg(test)]
mod tests;
