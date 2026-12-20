//! Records: a message with a payload, or an excise with none.
//!
//! - `ConsumerRecord` – a record without offset tracking, as a loader returns
//!   it and as a run passes it to each call.
//! - `UncommittedRecord` – a record with its offset guard. It is the member of
//!   a run.

use educe::Educe;
use tracing::{Span, debug};

use super::{ConsumerMessage, MessageProcessGuard, UncommittedEvent, UncommittedMessage};
use crate::consumer::partition::offsets::UncommittedOffset;
use crate::consumer::{Keyed, Uncommitted};
use crate::timers::store::TriggerStore;
use crate::{Key, Offset, Partition, Topic};

/// A message or excise record from the poll loop.
#[derive(Educe)]
#[educe(Clone, Debug(bound = ""))]
pub enum ConsumerRecord<P> {
    /// A record with a payload.
    Message(ConsumerMessage<P>),
    /// A record with no payload.
    Excise(ConsumerMessage<()>),
}

/// A message or an excise record with its offset guard: the member of a run.
///
/// It has no timer variant, so no run holds a timer. A run calls its records
/// in offset order, so an excise keeps its order with the messages of its key.
#[derive(Educe)]
#[educe(Debug(bound = ""))]
pub(crate) struct UncommittedRecord<P> {
    record: ConsumerRecord<P>,

    #[educe(Debug(ignore))]
    offset: UncommittedOffset,
}

impl<P> Keyed for ConsumerRecord<P> {
    type Key = Key;

    fn key(&self) -> &Self::Key {
        match self {
            Self::Message(message) => message.key(),
            Self::Excise(message) => message.key(),
        }
    }
}

impl<P> ConsumerRecord<P> {
    pub(crate) fn topic(&self) -> Topic {
        match self {
            Self::Message(message) => message.topic(),
            Self::Excise(message) => message.topic(),
        }
    }

    pub(crate) fn partition(&self) -> Partition {
        match self {
            Self::Message(message) => message.partition(),
            Self::Excise(message) => message.partition(),
        }
    }

    pub(crate) fn offset(&self) -> Offset {
        match self {
            Self::Message(message) => message.offset(),
            Self::Excise(message) => message.offset(),
        }
    }

    pub(crate) fn span(&self) -> Span {
        match self {
            Self::Message(message) => message.span(),
            Self::Excise(message) => message.span(),
        }
    }

    /// The process scope of the record, per
    /// [`ConsumerMessage::process_scope`].
    pub(crate) fn process_scope(&self) -> MessageProcessGuard {
        match self {
            Self::Message(message) => message.process_scope(),
            Self::Excise(excise) => excise.process_scope(),
        }
    }

    /// Releases the record's span and buffer permit.
    pub(crate) fn release(&self) {
        match self {
            Self::Message(message) => message.release(),
            Self::Excise(message) => message.release(),
        }
    }
}

impl<P> UncommittedRecord<P> {
    /// The record of a message.
    pub(crate) fn message(message: UncommittedMessage<P>) -> Self {
        let (message, offset) = message.into_inner();
        Self {
            record: ConsumerRecord::Message(message),
            offset,
        }
    }

    /// The record of an excise.
    pub(crate) fn excise(excise: UncommittedMessage<()>) -> Self {
        let (excise, offset) = excise.into_inner();
        Self {
            record: ConsumerRecord::Excise(excise),
            offset,
        }
    }

    /// The record without its offset guard.
    pub(crate) fn record(&self) -> &ConsumerRecord<P> {
        &self.record
    }
}

impl<P> Keyed for UncommittedRecord<P> {
    type Key = Key;

    fn key(&self) -> &Self::Key {
        self.record.key()
    }
}

impl<P: Send + Sync + 'static> Uncommitted for UncommittedRecord<P> {
    async fn commit(self) {
        debug!(
            topic = %self.record.topic(),
            partition = self.record.partition(),
            key = %self.key(),
            offset = self.record.offset(),
            "committing record"
        );
        self.offset.commit().await;
    }

    async fn abort(self) {
        debug!(
            topic = %self.record.topic(),
            partition = self.record.partition(),
            key = %self.key(),
            offset = self.record.offset(),
            "aborting record"
        );
        self.offset.abort().await;
    }
}

impl<T: TriggerStore, P> From<UncommittedRecord<P>> for UncommittedEvent<T, P> {
    fn from(UncommittedRecord { record, offset }: UncommittedRecord<P>) -> Self {
        match record {
            ConsumerRecord::Message(message) => Self::Message(message.into_uncommitted(offset)),
            ConsumerRecord::Excise(excise) => Self::Excise(excise.into_uncommitted(offset)),
        }
    }
}
