//! Core message types and processing for Kafka consumers.
//!
//! This module defines the message types used for processing Kafka messages and
//! timer events. It provides abstractions for acknowledging (commit or abort)
//! both message and timer deliveries.
//!
//! - `UncommittedEvent` – Unified enum for message and timer events requiring
//!   acknowledgment.
//! - `UncommittedMessage` – A Kafka message paired with offset-tracking state.
//! - `ConsumerMessage` – A clonable, offset-agnostic container for message
//!   data.
//! - `ConsumerMessageValue` – The raw data behind `ConsumerMessage`.
//! - `ConsumerRecord` and `UncommittedRecord` – A message or an excise record.

use arc_swap::ArcSwapOption;
use chrono::{DateTime, Utc};
use educe::Educe;
use opentelemetry::Context;
use std::sync::Arc;
use tokio::sync::OwnedSemaphorePermit;
use tracing::{Span, debug};

use crate::consumer::partition::offsets::UncommittedOffset;
use crate::consumer::{Keyed, Uncommitted};
use crate::peer::response::headers::{RequestHeaders, ResultRequest};
use crate::record::RecordId;
use crate::subsystem::SubsystemName;
use crate::timers::PendingTimer;
use crate::timers::store::TriggerStore;
use crate::{EventIdentity, Key, Offset, Partition, ProcessScope, SourceSystem, Topic};

mod record;

pub use record::ConsumerRecord;
pub(crate) use record::UncommittedRecord;

/// A unified event that must be explicitly committed or aborted.
///
/// This enum wraps either a Kafka message (`UncommittedMessage`) or a timer
/// event (`PendingTimer<T>`) and provides a single interface for acknowledging
/// both types of events.
///
/// # Type Parameters
///
/// * `T` – The `TriggerStore` implementation for the timer variant.
/// * `P` – The payload type carried by the message variant.
#[derive(Educe)]
#[educe(Debug(bound = ""))]
pub(crate) enum UncommittedEvent<T, P>
where
    T: TriggerStore,
{
    /// A message event requiring offset commit or abort.
    Message(UncommittedMessage<P>),

    /// An excise event requiring offset commit or abort.
    Excise(UncommittedMessage<()>),

    /// A timer event requiring commit or abort.
    Timer(PendingTimer<T>),
}

impl<T, P> Keyed for UncommittedEvent<T, P>
where
    T: TriggerStore,
{
    type Key = Key;

    fn key(&self) -> &Self::Key {
        match self {
            Self::Message(message) => message.key(),
            Self::Excise(message) => message.key(),
            Self::Timer(timer) => timer.key(),
        }
    }
}

/// A Kafka message with offset tracking for commit/abort semantics.
///
/// Wraps a `ConsumerMessage` and its corresponding `UncommittedOffset` handler.
#[derive(Educe)]
#[educe(Debug(bound = ""))]
pub struct UncommittedMessage<P> {
    inner: ConsumerMessage<P>,

    #[educe(Debug(ignore))]
    uncommitted_offset: UncommittedOffset,
}

impl<P> UncommittedMessage<P> {
    /// Returns the optional source system identifier from message headers.
    #[must_use]
    pub fn source_system(&self) -> Option<&SourceSystem> {
        self.inner.source_system()
    }

    /// Returns the message's Kafka topic.
    #[must_use]
    pub fn topic(&self) -> Topic {
        self.inner.topic()
    }

    /// Returns the message's partition index.
    #[must_use]
    pub fn partition(&self) -> Partition {
        self.inner.partition()
    }

    /// Returns the message's offset within the partition.
    #[must_use]
    pub fn offset(&self) -> Offset {
        self.inner.offset()
    }

    /// Returns the message's broker timestamp.
    #[must_use]
    pub fn timestamp(&self) -> &DateTime<Utc> {
        self.inner.timestamp()
    }

    /// Returns the message payload.
    #[must_use]
    pub fn payload(&self) -> &P {
        self.inner.payload()
    }

    /// Returns the tracing span associated with this message.
    ///
    /// Returns `Span::none()` if processing resources have been released.
    #[must_use]
    pub fn span(&self) -> Span {
        self.inner.span()
    }

    /// Decomposes into its inner `ConsumerMessage` and the offset-tracking
    /// guard.
    #[must_use]
    pub fn into_inner(self) -> (ConsumerMessage<P>, UncommittedOffset) {
        (self.inner, self.uncommitted_offset)
    }

    /// Returns the wrapped consumer message.
    ///
    /// Used by the partition loop to derive the event's keyed-state
    /// session before dispatch consumes the message.
    pub(crate) fn message(&self) -> &ConsumerMessage<P> {
        &self.inner
    }
}

impl<P: Send + Sync + 'static> Uncommitted for UncommittedMessage<P> {
    /// Commit the message offset to Kafka and log the action.
    async fn commit(self) {
        debug!(
            topic = self.topic().as_ref(),
            partition = self.partition(),
            key = self.key().as_ref(),
            offset = self.offset(),
            "committing message"
        );
        self.uncommitted_offset.commit().await;
    }

    /// Abort the message processing and log the action.
    async fn abort(self) {
        debug!(
            topic = self.topic().as_ref(),
            partition = self.partition(),
            key = self.key().as_ref(),
            offset = self.offset(),
            "aborting message"
        );
        self.uncommitted_offset.abort().await;
    }
}

impl<P> Keyed for UncommittedMessage<P> {
    type Key = Key;

    fn key(&self) -> &Self::Key {
        self.inner.key()
    }
}

impl<P: EventIdentity> EventIdentity for UncommittedMessage<P> {
    fn event_id(&self) -> Option<&str> {
        self.payload().event_id()
    }
}

/// RAII guard that releases processing resources (spans and permits) on drop.
///
/// Ensures deterministic cleanup when message processing completes, rather than
/// waiting for unpredictable garbage collection timing.
pub struct MessageProcessGuard(Arc<ArcSwapOption<ProcessingState>>);

impl Drop for MessageProcessGuard {
    fn drop(&mut self) {
        self.0.store(None);
    }
}

impl<P: Send + 'static> ProcessScope for UncommittedMessage<P> {
    type Guard = MessageProcessGuard;

    fn process_scope(&self) -> Self::Guard {
        self.inner.process_scope()
    }
}

impl<P> ConsumerRecord<P> {
    /// The process scope of the record, per [`ConsumerMessage::process_scope`].
    pub(crate) fn process_scope(&self) -> MessageProcessGuard {
        match self {
            Self::Message(message) => message.process_scope(),
            Self::Excise(excise) => excise.process_scope(),
        }
    }
}

/// A lightweight, clonable Kafka message without offset tracking.
///
/// Internally wraps its data in an `Arc<ConsumerMessageValue<P>>` with shared
/// processing state across clones.
#[derive(Educe)]
#[educe(Clone, Debug(bound = ""))]
pub struct ConsumerMessage<P> {
    value: Arc<ConsumerMessageValue<P>>,

    /// The request this consumer answers, derived from the record's request
    /// for the subsystem the reader answers for.
    request: Option<ResultRequest>,

    processing_state: Arc<ArcSwapOption<ProcessingState>>,
}

#[derive(Educe)]
#[educe(Debug)]
struct ProcessingState {
    /// Tracing span for this message.
    #[educe(Debug(ignore))]
    span: Span,

    /// Permit used to bound buffering.
    _permit: OwnedSemaphorePermit,
}

/// The full data and metadata for a consumer message.
///
/// Owned by `ConsumerMessage` and shared via `Arc`.
#[derive(Educe)]
#[educe(Debug(bound = ""))]
pub struct ConsumerMessageValue<P> {
    /// Optional header indicating the source system that produced the message.
    pub source_system: Option<SourceSystem>,

    /// The identity header of the record. A record of an older producer has
    /// none.
    pub(crate) record_id: Option<RecordId>,

    /// Name of the Kafka topic.
    pub topic: Topic,

    /// Index of the partition.
    pub partition: Partition,

    /// Offset of the message in the partition.
    pub offset: Offset,

    /// Message key, used for routing and deduplication.
    pub key: Key,

    /// Broker timestamp when the message was produced.
    pub timestamp: DateTime<Utc>,

    /// Message payload.
    #[educe(Debug(ignore))]
    pub payload: P,

    /// The record's validated request for handler results, for every
    /// subsystem it awaits. Each reader derives its own [`ResultRequest`] from
    /// it when it builds a [`ConsumerMessage`].
    ///
    /// Crate-internal deliberately: it is framework routing, not something
    /// every cross-language binding has to express.
    pub(crate) request: Option<RequestHeaders>,

    /// The producer's trace context from the record headers. It holds only
    /// remote trace identifiers and baggage, never a local span, so it is safe
    /// to cache and store.
    pub(crate) parent_context: Context,
}

#[cfg(test)]
impl<P: Default> Default for ConsumerMessageValue<P> {
    fn default() -> Self {
        Self {
            source_system: None,
            record_id: None,
            topic: "test-topic".into(),
            partition: 0,
            offset: 0,
            key: "test-key".into(),
            timestamp: Utc::now(),
            payload: P::default(),
            request: None,
            parent_context: Context::new(),
        }
    }
}

impl<P> ConsumerMessage<P> {
    /// Reports whether this consumer must respond to the message.
    #[must_use]
    pub fn response_requested(&self) -> bool {
        self.request.is_some()
    }

    /// Where a response to this message must go, when the record asked for one.
    pub(crate) fn request(&self) -> Option<ResultRequest> {
        self.request
    }

    /// Create a new `ConsumerMessage` that answers no request.
    #[must_use]
    pub fn new(value: ConsumerMessageValue<P>, span: Span, permit: OwnedSemaphorePermit) -> Self {
        Self::from_decoded(Arc::new(value), None, span, permit)
    }

    /// Create a `ConsumerMessage` from a decoded message with processing state.
    ///
    /// `responder` is the subsystem the reader answers for. The message
    /// answers the record's request only when the record awaits `responder`.
    #[must_use]
    pub(crate) fn from_decoded(
        value: Arc<ConsumerMessageValue<P>>,
        responder: Option<&SubsystemName>,
        span: Span,
        permit: OwnedSemaphorePermit,
    ) -> Self {
        let request = value
            .request
            .as_ref()
            .zip(responder)
            .and_then(|(request, responder)| request.addressed_to(responder));
        let processing_state = ArcSwapOption::from_pointee(ProcessingState {
            span,
            _permit: permit,
        })
        .into();

        Self {
            value,
            request,
            processing_state,
        }
    }

    /// Returns the shared message data, so a loader can cache the record.
    pub(crate) fn value(&self) -> &Arc<ConsumerMessageValue<P>> {
        &self.value
    }

    /// Returns the optional source system identifier.
    #[must_use]
    pub fn source_system(&self) -> Option<&SourceSystem> {
        self.value.source_system.as_ref()
    }

    /// The identity header of the record, if it has one.
    pub(crate) fn record_id(&self) -> Option<&RecordId> {
        self.value.record_id.as_ref()
    }

    /// Returns the message's topic.
    #[must_use]
    pub fn topic(&self) -> Topic {
        self.value.topic
    }

    /// Returns the message's partition.
    #[must_use]
    pub fn partition(&self) -> Partition {
        self.value.partition
    }

    /// Returns the message's offset.
    #[must_use]
    pub fn offset(&self) -> Offset {
        self.value.offset
    }

    /// Returns the message's timestamp.
    #[must_use]
    pub fn timestamp(&self) -> &DateTime<Utc> {
        &self.value.timestamp
    }

    /// Returns the message payload.
    #[must_use]
    pub fn payload(&self) -> &P {
        &self.value.payload
    }

    /// Returns the tracing span associated with this message.
    ///
    /// Returns `Span::none()` if processing resources have been released.
    #[must_use]
    pub fn span(&self) -> Span {
        let state = self.processing_state.load();
        state
            .as_deref()
            .map_or_else(Span::none, |state| state.span.clone())
    }

    /// A guard that releases the message's span and buffer permit when it
    /// drops. Every clone shares the guarded state. So a dispatch that ends
    /// the scope also releases a clone that a handler keeps after its call.
    /// The clone keeps its payload.
    pub(crate) fn process_scope(&self) -> MessageProcessGuard {
        MessageProcessGuard(Arc::clone(&self.processing_state))
    }

    /// Releases the message's span and buffer permit.
    pub(crate) fn release(&self) {
        self.processing_state.store(None);
    }

    /// Whether the message released its span and buffer permit.
    #[cfg(test)]
    pub(crate) fn is_released(&self) -> bool {
        self.processing_state.load().is_none()
    }

    /// Convert into `UncommittedMessage` by attaching offset-tracking state.
    #[must_use]
    pub fn into_uncommitted(self, uncommitted_offset: UncommittedOffset) -> UncommittedMessage<P> {
        UncommittedMessage {
            inner: self,
            uncommitted_offset,
        }
    }

    /// Create a test message with minimal dependencies.
    ///
    /// Creates a `ConsumerMessage` suitable for unit testing without requiring
    /// complex setup. Each message gets its own semaphore permit.
    ///
    /// # Errors
    ///
    /// Returns an error if semaphore permit acquisition fails (should never
    /// happen since the semaphore is created with 10 permits and we acquire
    /// 1).
    #[cfg(test)]
    pub fn for_testing(
        topic: Topic,
        partition: Partition,
        offset: Offset,
        key: Key,
        payload: P,
    ) -> color_eyre::Result<Self> {
        use color_eyre::eyre::eyre;
        use tokio::sync::Semaphore;

        let semaphore = Arc::new(Semaphore::new(10));
        let permit = semaphore
            .try_acquire_owned()
            .map_err(|e| eyre!("Semaphore should always have capacity: {e}"))?;

        Ok(Self::new(
            ConsumerMessageValue {
                source_system: None,
                record_id: None,
                topic,
                partition,
                offset,
                key,
                timestamp: Utc::now(),
                payload,
                request: None,
                parent_context: Context::new(),
            },
            Span::current(),
            permit,
        ))
    }
}

impl<P> Keyed for ConsumerMessage<P> {
    type Key = Key;

    fn key(&self) -> &Self::Key {
        &self.value.key
    }
}
