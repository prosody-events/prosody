//! The model producer: an outbox that answers each enqueue from a script.

use crate::Topic;
use crate::batch::{BatchAccessError, EnqueueError, Outbox, Record, SendError};
use crate::error::{ClassifyError, ErrorCategory};
use parking_lot::Mutex;
use quickcheck::{Arbitrary, Gen};
use serde_json::Value;
use std::collections::{HashSet, VecDeque};
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;
use tokio::task::yield_now;
use tokio::time::{Instant, sleep_until};
use tracing::Span;

/// The answer of the model producer to one enqueue. A delay is in
/// milliseconds from the enqueue.
#[derive(Clone, Copy, Debug)]
pub(super) enum Answer {
    /// The broker confirms the record after the delay.
    Delivers(u8),
    /// The delivery fails after the delay.
    Fails(u8),
    /// The queue has no room.
    Full,
    /// The enqueue failed.
    Failed,
}

/// A model producer. It answers each enqueue with the next scripted answer,
/// and with an immediate delivery when the script has no more answers. A
/// delivery wakes once before it completes, as a delivery report does. The
/// tag of a send is its payload, and the tag of an excise is the text of its
/// key.
#[derive(Clone, Default)]
pub(super) struct Model(Arc<Mutex<Broker>>);

#[derive(Default)]
struct Broker {
    answers: VecDeque<Answer>,
    timeout: Option<Duration>,
    /// The tags that the producer accepted, one list for each flush. A flush
    /// reads the send timeout once at its start, so that read starts a list.
    flushes: Vec<Vec<u8>>,
    /// The tags of the records that the broker confirmed.
    confirmed: Vec<u8>,
    /// The duplicate cache: the ids of confirmed records.
    cache: HashSet<u128>,
    /// Whether the broker confirmed an id twice.
    twice: bool,
}

impl Model {
    pub(super) fn new(answers: &[Answer], timeout: Option<Duration>) -> Self {
        Self(Arc::new(Mutex::new(Broker {
            answers: answers.iter().copied().collect(),
            timeout,
            ..Broker::default()
        })))
    }

    pub(super) fn flushes(&self) -> Vec<Vec<u8>> {
        self.0.lock().flushes.clone()
    }

    pub(super) fn confirmed(&self) -> Vec<u8> {
        self.0.lock().confirmed.clone()
    }

    /// Whether the broker confirmed an id twice.
    pub(super) fn twice(&self) -> bool {
        self.0.lock().twice
    }

    /// Clears the flushes and the confirmed tags of the last attempt.
    pub(super) fn clear(&self) {
        let mut broker = self.0.lock();
        broker.flushes.clear();
        broker.confirmed.clear();
    }
}

impl Outbox<Value> for Model {
    type Error = ModelError;
    type SendError = SendError<ModelError>;

    /// Holds a payload with a one-byte tag. Any other payload fails to
    /// serialize.
    fn hold(
        &self,
        topic: Topic,
        key: &str,
        payload: Value,
    ) -> Result<Option<Record>, Self::SendError> {
        let tag = payload
            .get("tag")
            .and_then(Value::as_u64)
            .map_or(Err(ModelError::Payload), |tag| {
                u8::try_from(tag).map_err(|_| ModelError::Payload)
            })
            .map_err(SendError::Serialization)?;
        let id = payload.get("id").and_then(Value::as_u64).map(u128::from);
        if id.is_some_and(|id| self.sent(id)) {
            return Ok(None);
        }
        Ok(Some(record(topic, key, tag, id)))
    }

    fn excise(&self, topic: Topic, key: &str) -> Result<Record, BatchAccessError> {
        Ok(Record::new(topic, key, None, None))
    }

    fn sent(&self, id: u128) -> bool {
        self.0.lock().cache.contains(&id)
    }

    fn send_timeout(&self) -> Option<Duration> {
        let mut broker = self.0.lock();
        broker.flushes.push(Vec::new());
        broker.timeout
    }

    fn enqueue<'a>(
        &'a self,
        record: &'a Record,
        _span: &Span,
    ) -> Result<impl Future<Output = Result<(), ModelError>> + Send + 'a, EnqueueError<ModelError>>
    {
        let tag = match record.payload.as_deref() {
            Some(payload) => payload.first().copied(),
            None => record.key.parse().ok(),
        };
        let mut broker = self.0.lock();
        let (delay, delivers) = match broker.answers.pop_front() {
            None => (0, true),
            Some(Answer::Delivers(delay)) => (delay, true),
            Some(Answer::Fails(delay)) => (delay, false),
            Some(Answer::Full) => return Err(EnqueueError::Full(ModelError::Full)),
            Some(Answer::Failed) => return Err(EnqueueError::Failed(ModelError::Failed)),
        };
        if let Some(flush) = broker.flushes.last_mut() {
            flush.extend(tag);
        }
        drop(broker);
        let due = Instant::now() + Duration::from_millis(delay.into());
        Ok(async move {
            yield_now().await;
            if Instant::now() < due {
                sleep_until(due).await;
            }
            if !delivers {
                return Err(ModelError::Lost);
            }
            let mut broker = self.0.lock();
            broker.confirmed.extend(tag);
            broker.twice |= record.id.is_some_and(|id| !broker.cache.insert(id));
            Ok(())
        })
    }

    fn stopped(&self) -> ModelError {
        ModelError::Stopped
    }
}

impl Arbitrary for Answer {
    fn arbitrary(g: &mut Gen) -> Self {
        let delay = u8::arbitrary(g) % 50;
        match u8::arbitrary(g) % 6 {
            0 => Self::Fails(delay),
            1 => Self::Full,
            2 => Self::Failed,
            _ => Self::Delivers(delay),
        }
    }
}

/// A held record whose payload is its tag.
pub(super) fn record(topic: Topic, key: &str, tag: u8, id: Option<u128>) -> Record {
    Record::new(topic, key, Some(Box::new([tag])), id)
}

#[derive(Debug, Eq, Error, PartialEq)]
pub(super) enum ModelError {
    #[error("the queue is full")]
    Full,
    #[error("the enqueue failed")]
    Failed,
    #[error("the delivery failed")]
    Lost,
    #[error("the flush stopped")]
    Stopped,
    #[error("the payload has no tag of one byte")]
    Payload,
}

impl ClassifyError for ModelError {
    fn classify_error(&self) -> ErrorCategory {
        match self {
            Self::Full | Self::Lost | Self::Stopped => ErrorCategory::Transient,
            Self::Failed | Self::Payload => ErrorCategory::Permanent,
        }
    }
}
