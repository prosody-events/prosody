//! The send batch: the records that a handler sends through its context.

use super::super::{HoldError, Signal};
use crate::consumer::event_context::EventContextError;
use crate::error::ClassifyError;
use crate::otel::{context_with_parent, mark_failed};
use crate::{Key, Topic};
use futures::FutureExt;
use opentelemetry::Context;
use smallvec::SmallVec;
use std::future::Ready;
use std::mem::replace;
use std::pin::pin;
use std::time::Duration;
use tokio::select;
use tokio::task::coop::cooperative;
use tokio::time::{Instant, sleep};
use tracing::field::Empty;
use tracing::{Span, info_span};
use tracing_opentelemetry::OpenTelemetrySpanExt;

/// The wait between two tries to enqueue into a full producer queue.
const QUEUE_POLL: Duration = Duration::from_millis(100);

/// One held record. Its payload serialized at the call.
pub struct Record {
    pub(crate) topic: Topic,
    pub(crate) key: Key,
    /// `None` for an excise.
    pub(crate) payload: Option<Box<[u8]>>,
    /// The duplicate hash of the record's event id, if it has one.
    pub(crate) id: Option<u128>,
    /// The trace context of the call.
    context: Context,
}

/// The held records of one attempt, in call order.
///
/// A flush enqueues them in that order, so the producer keeps the order
/// within each topic-partition. A flush removes each record whose delivery it
/// confirmed, so a later flush sends no record twice. The object holds at most
/// one record for each event id, topic, and key.
#[derive(Default)]
pub(crate) struct Sends(SmallVec<[Record; 1]>);

/// Where the held records of a leaf go. `()` has no producer, so each send
/// fails `Unregistered`.
pub trait Outbox<P>: Clone + Send + Sync + 'static {
    /// The error of a held send.
    type SendError: EventContextError + From<HoldError>;

    /// The error of a flush.
    type Error: EventContextError;

    /// Builds the held record of a send. Returns `None` when the producer
    /// already sent a record with the payload's event id to `topic` and
    /// `key`.
    ///
    /// # Errors
    ///
    /// Returns `Unregistered` without a producer, and the codec's error when
    /// the payload does not serialize.
    fn hold(&self, topic: Topic, key: &str, payload: P) -> Result<Option<Record>, Self::SendError>;

    /// Builds the held record of an excise.
    ///
    /// # Errors
    ///
    /// Returns `Unregistered` without a producer.
    fn excise(&self, topic: Topic, key: &str) -> Result<Record, HoldError>;

    /// Whether the producer already sent the record with duplicate hash `id`.
    /// A producer without a duplicate cache knows no record.
    fn sent(&self, id: u128) -> bool;

    /// The longest wait of one flush for room in the producer queue. `None`
    /// waits until the signal fires.
    fn send_timeout(&self) -> Option<Duration>;

    /// Enqueues `record` at once, with the trace context of `span`. The
    /// returned future completes when the broker confirms the record.
    ///
    /// # Errors
    ///
    /// Returns [`Enqueue::Full`] when the producer queue has no room.
    fn enqueue<'a>(
        &'a self,
        record: &'a Record,
        span: &Span,
    ) -> Result<impl Future<Output = Result<(), Self::Error>> + Send + 'a, Enqueue<Self::Error>>;

    /// The error of a flush that the signal stopped. Its result is unknown.
    fn stopped(&self) -> Self::Error;
}

/// A failed enqueue.
#[derive(Debug)]
pub enum Enqueue<E> {
    /// The producer queue has no room. The error applies when the wait ends.
    Full(E),
    /// The enqueue failed.
    Failed(E),
}

impl Record {
    /// A record that a call holds now.
    pub(crate) fn new(
        topic: Topic,
        key: &str,
        payload: Option<Box<[u8]>>,
        id: Option<u128>,
    ) -> Self {
        Self {
            topic,
            key: key.into(),
            payload,
            id,
            context: Span::current().context(),
        }
    }

    /// The span of a send or an excise, as a child of the call's trace
    /// context. It has the fields of the span of `ProsodyProducer::send_owned`.
    /// One span covers the enqueue and the delivery of the record.
    fn span(&self) -> Span {
        let span = if let Some(payload) = &self.payload {
            info_span!(
                "send",
                otel.kind = "producer",
                messaging.system = "kafka",
                topic = %self.topic,
                key = %self.key,
                payload_size = payload.len() as i64,
                partition = Empty,
                offset = Empty,
                timestamp = Empty,
            )
        } else {
            info_span!(
                "excise",
                otel.kind = "producer",
                messaging.system = "kafka",
                topic = %self.topic,
                key = %self.key,
                partition = Empty,
                offset = Empty,
                timestamp = Empty,
            )
        };
        context_with_parent(&span, self.context.clone());
        span
    }
}

impl Sends {
    /// Whether the object holds no record.
    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Holds `record` after the others. Drops it when a held record has its
    /// event id. The id's hash binds the topic and the key. The search is a
    /// scan, because an attempt holds few records.
    pub(crate) fn push(&mut self, record: Record) {
        if record
            .id
            .is_none_or(|id| self.0.iter().all(|held| held.id != Some(id)))
        {
            self.0.push(record);
        }
    }

    /// Puts the unsent records of a commit's flush before the records that
    /// came during the flush.
    pub(crate) fn restore(&mut self, unsent: Self) {
        for record in replace(self, unsent).0 {
            self.push(record);
        }
    }

    /// Sends the held records and removes each record whose delivery it
    /// confirmed.
    ///
    /// The flush enqueues the records in order. A full queue waits for room,
    /// at most for the producer's send timeout in one flush, and the waiting
    /// record goes first. An enqueue error ends the enqueues. The flush then
    /// waits for each delivery in flight. When the signal fires, the flush
    /// keeps each delivery that is ready and stops.
    ///
    /// # Errors
    ///
    /// Returns the most severe failure.
    pub(crate) async fn flush<P, O>(
        &mut self,
        outbox: &O,
        signal: Signal<'_>,
    ) -> Result<(), O::Error>
    where
        O: Outbox<P>,
    {
        let deadline = outbox
            .send_timeout()
            .map(|timeout| Instant::now() + timeout);
        let mut sent: SmallVec<[bool; 1]> = SmallVec::from_elem(false, self.0.len());
        let mut waits = SmallVec::<[_; 1]>::with_capacity(self.0.len());
        let mut failure = None;
        for (index, record) in self.0.iter().enumerate() {
            if record.id.is_some_and(|id| outbox.sent(id)) {
                sent[index] = true;
                continue;
            }
            let span = record.span();
            match cooperative(enqueue(outbox, record, &span, deadline, signal)).await {
                Ok(delivery) => waits.push((index, delivery, span)),
                Err(error) => {
                    mark_failed(&span, &error);
                    failure = Some(error);
                    break;
                }
            }
        }

        let mut stopped = false;
        for (index, delivery, span) in waits {
            let mut delivery = pin!(delivery);
            let result = if stopped {
                delivery.now_or_never()
            } else {
                select! {
                    biased;
                    result = cooperative(delivery.as_mut()) => Some(result),
                    () = signal.on_cancel() => {
                        stopped = true;
                        delivery.now_or_never()
                    }
                }
            };
            match result {
                Some(Ok(())) => sent[index] = true,
                Some(Err(error)) => {
                    mark_failed(&span, &error);
                    failure = Some(worst(failure, error));
                }
                None => {}
            }
        }
        if stopped {
            failure = Some(worst(failure, outbox.stopped()));
        }

        let mut sent = sent.into_iter();
        self.0.retain(|_| !sent.next().unwrap_or_default());
        failure.map_or(Ok(()), Err)
    }
}

impl<P: Send + Sync + 'static> Outbox<P> for () {
    type Error = HoldError;
    type SendError = HoldError;

    fn hold(&self, _topic: Topic, _key: &str, _payload: P) -> Result<Option<Record>, HoldError> {
        Err(HoldError::Unregistered)
    }

    fn excise(&self, _topic: Topic, _key: &str) -> Result<Record, HoldError> {
        Err(HoldError::Unregistered)
    }

    fn sent(&self, _id: u128) -> bool {
        false
    }

    fn send_timeout(&self) -> Option<Duration> {
        None
    }

    /// No record reaches it, because each hold fails.
    fn enqueue<'a>(
        &'a self,
        _record: &'a Record,
        _span: &Span,
    ) -> Result<impl Future<Output = Result<(), HoldError>> + Send + 'a, Enqueue<HoldError>> {
        Err::<Ready<_>, _>(Enqueue::Failed(HoldError::Unregistered))
    }

    fn stopped(&self) -> HoldError {
        HoldError::Unregistered
    }
}

/// Enqueues `record`. A full queue waits for room until `deadline` or the
/// signal.
async fn enqueue<'a, P, O: Outbox<P>>(
    outbox: &'a O,
    record: &'a Record,
    span: &Span,
    deadline: Option<Instant>,
    signal: Signal<'_>,
) -> Result<impl Future<Output = Result<(), O::Error>> + Send + 'a, O::Error> {
    loop {
        match outbox.enqueue(record, span) {
            Ok(delivery) => return Ok(delivery),
            Err(Enqueue::Full(_)) if deadline.is_none_or(|deadline| Instant::now() < deadline) => {
                select! {
                    () = sleep(QUEUE_POLL) => {}
                    () = signal.on_cancel() => return Err(outbox.stopped()),
                }
            }
            Err(Enqueue::Full(error) | Enqueue::Failed(error)) => return Err(error),
        }
    }
}

/// The more severe of two failures. The earlier one wins a tie.
fn worst<E: ClassifyError>(failure: Option<E>, error: E) -> E {
    match failure {
        Some(failure)
            if failure.classify_error().severity() >= error.classify_error().severity() =>
        {
            failure
        }
        _ => error,
    }
}
