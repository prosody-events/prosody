//! The send batch: the records that a handler sends through its context.

use super::super::{BatchAccessError, CancelSignal};
use super::Answer;
use crate::consumer::event_context::EventContextError;
use crate::error::ClassifyError;
use crate::otel::{context_with_parent, mark_failed};
use crate::record::{RecordId, Sender};
use crate::{Key, Topic};
use futures::FutureExt;
use opentelemetry::Context;
use smallvec::SmallVec;
use std::future::{Ready, ready};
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
    /// The identity of the record.
    pub(crate) id: RecordId,
    /// The trace context of the call.
    context: Context,
}

/// The held records since the last commit, in call order.
///
/// A flush enqueues every held record in that order, so the producer keeps
/// the order within each topic-partition. The last record of a key on the
/// topic is then the last record that the handler sent for it. Do not drop
/// a held record: a replay must send each record again, so that the topic
/// and each consumer end on the same record. The discard of a failed call
/// drops the records of that call only, and the replay of its message sends
/// them again.
#[derive(Default)]
pub struct Sends(SmallVec<[Record; 1]>);

/// Where the held records of a leaf go. `()` has no producer, so each send
/// fails `Unregistered`.
pub trait Outbox<P>: Clone + Send + Sync + 'static {
    /// The error of a held send.
    type SendError: EventContextError + From<BatchAccessError>;

    /// The error of a flush.
    type Error: EventContextError;

    /// Builds the held record of a send from `sender`. Its identity is the
    /// payload's event id, else the [`RecordId::derived`] identity of its
    /// serialized payload. See [`RecordId::of`].
    ///
    /// # Errors
    ///
    /// Returns `Unregistered` without a producer, and the codec's error when
    /// the payload does not serialize.
    fn hold(
        &self,
        topic: Topic,
        key: &str,
        sender: Sender,
        payload: P,
    ) -> Result<Record, Self::SendError>;

    /// Builds the held record of an excise from `sender`, with its
    /// [`RecordId::derived`] identity.
    ///
    /// # Errors
    ///
    /// Returns `Unregistered` without a producer.
    fn excise(&self, topic: Topic, key: &str, sender: Sender) -> Result<Record, BatchAccessError>;

    /// The bytes of `record` that this outbox sends. See [`Record::bytes`].
    fn bytes(&self, record: &Record) -> usize;

    /// The longest wait of one flush for room in the producer queue. `None`
    /// waits until the signal fires.
    fn send_timeout(&self) -> Option<Duration>;

    /// Enqueues `record` immediately, with the trace context of `span`. The
    /// returned future completes when the broker confirms the record.
    ///
    /// # Errors
    ///
    /// Returns [`EnqueueError::Full`] when the producer queue has no room.
    fn enqueue<'a>(
        &'a self,
        record: &'a Record,
        span: &Span,
    ) -> Result<impl Future<Output = Result<(), Self::Error>> + Send + 'a, EnqueueError<Self::Error>>;

    /// The error of a flush that the signal stopped. Its result is unknown.
    fn stopped(&self) -> Self::Error;

    /// Delivers one held answer, until `cancel` fires. Only the outbox that
    /// the respond layer builds has a route for answers. Another outbox
    /// drops the answer, which counts it as stopped.
    fn answer(&self, answer: Answer, cancel: CancelSignal<'_>) -> impl Future<Output = ()> + Send;
}

/// A failed enqueue.
#[derive(Debug)]
pub enum EnqueueError<E> {
    /// The producer queue has no room. The error applies when the wait ends.
    Full(E),
    /// The enqueue failed.
    Failed(E),
}

impl Record {
    /// A record with identity `id` that a call holds now.
    pub(crate) fn new(topic: Topic, key: &str, payload: Option<Box<[u8]>>, id: RecordId) -> Self {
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
    pub(crate) fn span(&self) -> Span {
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

    /// The bytes of the record before compression: its key, its value, and
    /// the name and value of each header that `ProsodyProducer::record` adds
    /// for `source_system`.
    ///
    /// It always counts a trace parent and a trace state, because the send
    /// span can start a trace that the call context lacks, and a reservation
    /// must never undercount.
    pub(crate) fn bytes(&self, source_system: &str) -> usize {
        use crate::SOURCE_SYSTEM_HEADER;
        use crate::propagator::new_propagator;
        use crate::record::RECORD_ID_HEADER;
        use opentelemetry::propagation::{Injector, TextMapCompositePropagator, TextMapPropagator};
        use std::sync::LazyLock;

        const TRACEPARENT: &str = "traceparent";
        const TRACEPARENT_VALUE: usize = 55;
        const TRACESTATE: &str = "tracestate";
        static PROPAGATOR: LazyLock<TextMapCompositePropagator> = LazyLock::new(new_propagator);

        /// Counts the bytes of each header that a propagator sets.
        #[derive(Default)]
        struct Count {
            bytes: usize,
            parent: bool,
        }

        impl Injector for Count {
            fn set(&mut self, key: &str, value: String) {
                self.bytes += key.len() + value.len();
                self.parent |= key == TRACEPARENT;
            }
        }

        let mut trace = Count::default();
        PROPAGATOR.inject_context(&self.context, &mut trace);
        if !trace.parent {
            trace.bytes += TRACEPARENT.len() + TRACEPARENT_VALUE + TRACESTATE.len();
        }
        self.key.len()
            + self.payload.as_ref().map_or(0, |payload| payload.len())
            + SOURCE_SYSTEM_HEADER.len()
            + source_system.len()
            + RECORD_ID_HEADER.len()
            + self.id.as_str().len()
            + trace.bytes
    }
}

impl Sends {
    /// Whether the object holds no record.
    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Holds `record` after the others.
    pub(crate) fn push(&mut self, record: Record) {
        self.0.push(record);
    }

    /// The held records, in call order.
    #[cfg(test)]
    pub(crate) fn records(&self) -> &[Record] {
        &self.0
    }

    /// The count of held records.
    pub(crate) fn len(&self) -> usize {
        self.0.len()
    }

    /// Drops each held record after the first `len`.
    pub(crate) fn truncate(&mut self, len: usize) {
        self.0.truncate(len);
    }

    /// Sends the held records.
    ///
    /// The flush enqueues the records in order. A full queue waits for room,
    /// at most for the producer's send timeout in one flush, and the waiting
    /// record goes first. An enqueue error ends the enqueues. The flush then
    /// waits for each pending delivery. When the signal cancels, the flush
    /// completes each delivery that is ready. The result of each other
    /// delivery is unknown, so it fails `stopped`.
    ///
    /// # Errors
    ///
    /// Returns the most severe failure.
    pub(crate) async fn flush<P, O>(
        self,
        outbox: &O,
        cancel: CancelSignal<'_>,
    ) -> Result<(), O::Error>
    where
        O: Outbox<P>,
    {
        let deadline = outbox
            .send_timeout()
            .map(|timeout| Instant::now() + timeout);
        let mut waits = SmallVec::<[_; 1]>::with_capacity(self.0.len());
        let mut failure = None;
        for record in &self.0 {
            let span = record.span();
            match cooperative(enqueue(outbox, record, &span, deadline, cancel)).await {
                Ok(delivery) => waits.push((delivery, span)),
                Err(error) => {
                    mark_failed(&span, &error);
                    failure = Some(error);
                    break;
                }
            }
        }

        // A fired signal completes `on_cancel` immediately, so each later
        // delivery only polls.
        for (delivery, span) in waits {
            let mut delivery = pin!(delivery);
            let result = select! {
                biased;
                result = cooperative(delivery.as_mut()) => Some(result),
                () = cancel.on_cancel() => delivery.now_or_never(),
            };
            match result {
                Some(Ok(())) => {}
                Some(Err(error)) => {
                    mark_failed(&span, &error);
                    failure = Some(worst(failure, error));
                }
                None => failure = Some(worst(failure, outbox.stopped())),
            }
        }
        failure.map_or(Ok(()), Err)
    }
}

impl<P: Send + Sync + 'static> Outbox<P> for () {
    type Error = BatchAccessError;
    type SendError = BatchAccessError;

    fn hold(
        &self,
        _topic: Topic,
        _key: &str,
        _sender: Sender,
        _payload: P,
    ) -> Result<Record, BatchAccessError> {
        Err(BatchAccessError::Unregistered)
    }

    fn excise(
        &self,
        _topic: Topic,
        _key: &str,
        _sender: Sender,
    ) -> Result<Record, BatchAccessError> {
        Err(BatchAccessError::Unregistered)
    }

    /// No record reaches it, because each hold fails.
    fn bytes(&self, record: &Record) -> usize {
        record.bytes("")
    }

    fn send_timeout(&self) -> Option<Duration> {
        None
    }

    /// No record reaches it, because each hold fails.
    fn enqueue<'a>(
        &'a self,
        _record: &'a Record,
        _span: &Span,
    ) -> Result<
        impl Future<Output = Result<(), BatchAccessError>> + Send + 'a,
        EnqueueError<BatchAccessError>,
    > {
        Err::<Ready<_>, _>(EnqueueError::Failed(BatchAccessError::Unregistered))
    }

    fn stopped(&self) -> BatchAccessError {
        BatchAccessError::Unregistered
    }

    /// No respond layer wraps it, so it has no route for an answer.
    fn answer(
        &self,
        _answer: Answer,
        _cancel: CancelSignal<'_>,
    ) -> impl Future<Output = ()> + Send {
        ready(())
    }
}

/// Enqueues `record`. A full queue waits for room until `deadline` or the
/// signal.
async fn enqueue<'a, P, O: Outbox<P>>(
    outbox: &'a O,
    record: &'a Record,
    span: &Span,
    deadline: Option<Instant>,
    cancel: CancelSignal<'_>,
) -> Result<impl Future<Output = Result<(), O::Error>> + Send + 'a, O::Error> {
    loop {
        match outbox.enqueue(record, span) {
            Ok(delivery) => return Ok(delivery),
            Err(EnqueueError::Full(_))
                if deadline.is_none_or(|deadline| Instant::now() < deadline) =>
            {
                select! {
                    () = sleep(QUEUE_POLL) => {}
                    () = cancel.on_cancel() => return Err(outbox.stopped()),
                }
            }
            Err(EnqueueError::Full(error) | EnqueueError::Failed(error)) => return Err(error),
        }
    }
}

/// The more severe of two failures. The earlier one wins a tie.
fn worst<E: ClassifyError>(failure: Option<E>, error: E) -> E {
    let severity = |error: &E| error.classify_error().severity();
    failure
        .filter(|failure| severity(failure) >= severity(&error))
        .unwrap_or(error)
}
