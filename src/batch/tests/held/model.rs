//! The model producer: an outbox that answers each enqueue from a script, and
//! records each answer that a flush delivers.

use crate::Topic;
use crate::batch::{
    Answer, BatchAccessError, CancelSignal, EnqueueError, Outbox, Record, SendError, Unsent,
};
use crate::error::{ClassifyError, ErrorCategory};
use crate::peer::metrics::PeerMetrics;
use crate::peer::response::RequestId;
use crate::peer::response::frame::FrameHeader;
use crate::peer::response::headers::RequestDeadline;
use crate::peer::response::sender::{DropReason, PreparedResponse};
use crate::peer::router::PeerId;
use crate::record::{RecordId, Sender};
use crate::subsystem::SubsystemName;
use color_eyre::eyre::Result;
use opentelemetry::Context;
use parking_lot::Mutex;
use quickcheck::{Arbitrary, Gen};
use serde_json::Value;
use std::collections::VecDeque;
use std::future::ready;
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;
use tokio::task::yield_now;
use tokio::time::{Instant, sleep_until};
use tracing::Span;
use uuid::Uuid;

/// The answer of the model producer to one enqueue. A delay is in
/// milliseconds from the enqueue.
#[derive(Clone, Copy, Debug)]
pub(super) enum Reply {
    /// The broker confirms the record after the delay.
    Delivers(u8),
    /// The delivery fails after the delay.
    Fails(u8),
    /// The queue has no room.
    Full,
    /// The enqueue failed.
    Failed,
}

/// A model producer. It answers each enqueue with the next scripted reply,
/// and with an immediate delivery when the script has no more replies. A
/// delivery wakes once before it completes, as a delivery report does. The
/// tag of a send is its payload, and the tag of an excise is the text of its
/// key.
#[derive(Clone, Default)]
pub(crate) struct Model(Arc<Mutex<Broker>>);

#[derive(Default)]
struct Broker {
    replies: VecDeque<Reply>,
    timeout: Option<Duration>,
    /// The tags that the producer accepted, one list for each flush. A flush
    /// reads the send timeout once at its start, so that read starts a list.
    flushes: Vec<Vec<u8>>,
    /// The tag and the identity of each record that the broker confirmed.
    confirmed: Vec<(u8, RecordId)>,
    /// The tags of the answers that the flushes delivered.
    answered: Vec<u8>,
}

impl Model {
    pub(super) fn new(replies: &[Reply], timeout: Option<Duration>) -> Self {
        Self(Arc::new(Mutex::new(Broker {
            replies: replies.iter().copied().collect(),
            timeout,
            ..Broker::default()
        })))
    }

    pub(crate) fn flushes(&self) -> Vec<Vec<u8>> {
        self.0.lock().flushes.clone()
    }

    pub(crate) fn confirmed(&self) -> Vec<u8> {
        self.0
            .lock()
            .confirmed
            .iter()
            .map(|(tag, _)| *tag)
            .collect()
    }

    /// The tag and the identity of each confirmed record, in confirmation
    /// order.
    pub(crate) fn published(&self) -> Vec<(u8, RecordId)> {
        self.0.lock().confirmed.clone()
    }

    /// The tags of the delivered answers, in delivery order.
    pub(super) fn answered(&self) -> Vec<u8> {
        self.0.lock().answered.clone()
    }

    /// Clears the flushes, the confirmed tags, and the answers of the last
    /// attempt.
    pub(super) fn clear(&self) {
        let mut broker = self.0.lock();
        broker.flushes.clear();
        broker.confirmed.clear();
        broker.answered.clear();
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
        sender: Sender,
        payload: Value,
    ) -> Result<Record, Self::SendError> {
        let tag = payload
            .get("tag")
            .and_then(Value::as_u64)
            .map_or(Err(ModelError::Payload), |tag| {
                u8::try_from(tag).map_err(|_| ModelError::Payload)
            })
            .map_err(SendError::Serialization)?;
        let id = RecordId::derived(sender, topic, key, Some(&[tag]));
        Ok(Record::new(topic, key, Some(Box::new([tag])), id))
    }

    fn excise(&self, topic: Topic, key: &str, sender: Sender) -> Result<Record, BatchAccessError> {
        let id = RecordId::derived(sender, topic, key, None);
        Ok(Record::new(topic, key, None, id))
    }

    fn bytes(&self, record: &Record) -> usize {
        record.bytes("")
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
        let (delay, delivers) = match broker.replies.pop_front() {
            None => (0, true),
            Some(Reply::Delivers(delay)) => (delay, true),
            Some(Reply::Fails(delay)) => (delay, false),
            Some(Reply::Full) => return Err(EnqueueError::Full(ModelError::Full)),
            Some(Reply::Failed) => return Err(EnqueueError::Failed(ModelError::Failed)),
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
            let id = record.id.clone();
            self.0.lock().confirmed.extend(tag.map(|tag| (tag, id)));
            Ok(())
        })
    }

    fn stopped(&self) -> ModelError {
        ModelError::Stopped
    }

    /// Records the tag of `answer`, the first byte of its request id.
    fn answer(&self, answer: Answer, _signal: CancelSignal<'_>) -> impl Future<Output = ()> + Send {
        let [tag, ..] = answer.response.header().request.into_bytes();
        self.0.lock().answered.push(tag);
        ready(())
    }
}

impl Arbitrary for Reply {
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

/// A held answer whose request id repeats its tag.
pub(super) fn answer(tag: u8) -> Result<Answer> {
    let header = FrameHeader {
        target: PeerId::from_bytes([0; 16]),
        request: RequestId::from_bytes([tag; 16]),
        subsystem: SubsystemName::try_new("held")?,
        relay: None,
    };
    Ok(Answer {
        response: PreparedResponse::Rejected(header, DropReason::EncodeFailed),
        trace: Context::new(),
        deadline: RequestDeadline::from_unix_micros(0),
        unsent: Unsent::new(&PeerMetrics::default()),
    })
}

/// A held record whose payload is its tag.
pub(super) fn record(topic: Topic, key: &str, tag: u8) -> Record {
    Record::new(topic, key, Some(Box::new([tag])), Uuid::nil().into())
}

#[derive(Debug, Eq, Error, PartialEq)]
pub(crate) enum ModelError {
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
