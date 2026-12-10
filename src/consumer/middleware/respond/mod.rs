//! Answering a handler result that a Kafka record requested.
//!
//! A Kafka record can name a request, a peer and the subsystems it awaits. When
//! this consumer answers for one of them, the parsed request rides the message.
//! This layer wraps the user's handler inside the leaf. When a call returns
//! `Ok` for a requesting message, the layer frames the answer and holds it
//! beside the sends and timer calls of the call. The flush that applies the
//! work of the call delivers the answer: a `commit()` after the call returns,
//! or phase 1 at the end of the attempt. The answers of one flush go out
//! concurrently. They have no order among them, and no order relative to the
//! save of the keyed state.
//!
//! Prosody sends each requested answer at least once, so a retry, a split
//! replay, or a failed save after a flush can send a second answer, and the
//! requester keeps the first.
//!
//! A failed call holds no answer. A final failure answers from
//! [`after_commit`](FallibleHandler::after_commit) with its category and
//! display text in Prosody's protocol. The layer never reads an error category
//! to make that decision, so a transient failure that exhausts its retries
//! answers while the attempts before it stay silent. A phase failure after an
//! `Ok` answer sends no failure answer.
//!
//! An answer reports the result of the handler, never the durability of the
//! work behind it. Two live paths answer nothing. Dedup fires no inner call for
//! a duplicate, so its requester waits out its deadline. A delivery can also
//! drop. A requester therefore always needs a deadline.
use super::FallibleHandler;
use super::handler::{HandlerMethod, OnExcise, OnMessage};
use super::providers::LeafHandler;
use crate::Topic;
use crate::batch::{
    Answer, BatchAccessError, CancelSignal, EnqueueError, Outbox, Record, hold_answer,
};
use crate::codec::Codec;
use crate::consumer::DemandType;
use crate::consumer::event_context::EventContext;
use crate::consumer::message::ConsumerMessage;
use crate::error::{ClassifyError, ErrorCategory};
use crate::peer::response::headers::ResultRequest;
use crate::peer::response::sender::{DropReason, PeerMetricSource, ResponseRoute, stage};
use crate::subsystem::SubsystemName;
use crate::timers::Trigger;
use educe::Educe;
use opentelemetry::Context;
use std::convert::Infallible;
use std::fmt::Display;
use std::future::pending;
use std::marker::PhantomData;
use std::time::Duration;
use thiserror::Error;
use tracing::Span;
use tracing_opentelemetry::OpenTelemetrySpanExt;

#[cfg(test)]
mod tests;

/// The metadata needed to answer one requesting message.
///
/// The message supplies the request and trace. A deferred reload therefore
/// answers the request in its record's trace.
///
/// The capture happens while the message's processing state is live, so
/// `message.span()` is never `Span::none()` and the response leg can never
/// open as a root of its own trace.
#[derive(Debug)]
struct ResultDelivery {
    request: ResultRequest,
    trace: Context,
}

/// A failed result and its [`ResultDelivery`] carrier. The carrier rides to
/// [`after_commit`](FallibleHandler::after_commit), which answers a final
/// failure. Its error implementation keeps the display text and source.
#[derive(Debug, Error)]
#[error("{inner}")]
pub(crate) struct Responded<T> {
    #[source]
    inner: T,
    meta: Option<ResultDelivery>,
}

/// Wraps the user's handler inside the leaf. It holds the answer of each call
/// that returns `Ok`, and answers a final failure from its commit hook.
///
/// The route comes from the process router, and it always tries local
/// delivery before network delivery. `subsystem` is the name this consumer
/// answers requests for. The decode path and this layer use the same value.
#[derive(Educe)]
#[educe(Clone(bound(H: Clone, R: Clone)))]
pub(crate) struct RespondHandler<H, C, R> {
    handler: H,
    route: R,
    subsystem: SubsystemName,
    codec: PhantomData<fn() -> C>,
}

/// The outbox of a responding leaf: the leaf's own outbox for sends, and the
/// route that delivers the held answers.
#[derive(Clone)]
pub(crate) struct Answering<O, R> {
    outbox: O,
    route: R,
}

impl<H, C, R> RespondHandler<H, C, R>
where
    H: FallibleHandler,
    C: Codec<Payload = H::Output>,
    R: ResponseRoute + PeerMetricSource,
{
    /// Frames the answer to `delivery` from `result`.
    fn frame<E>(&self, delivery: ResultDelivery, result: Result<&C::Payload, &E>) -> Answer
    where
        E: ClassifyError + Display,
    {
        let ResultDelivery { request, trace } = delivery;
        let header = request.delivery_header(self.subsystem.clone());
        Answer {
            response: stage::<C, _, _>(&self.route, header, result),
            trace,
            deadline: request.deadline(),
        }
    }

    /// Calls the handler. An `Ok` result of a requesting message holds its
    /// answer in the attempt of the call. A call that ended before the hold
    /// drops the answer as `stopped`.
    async fn handle<M, C2>(
        &self,
        context: C2,
        message: ConsumerMessage<M::MessagePayload>,
        demand_type: DemandType,
    ) -> Result<H::Output, Responded<H::Error>>
    where
        M: HandlerMethod<H>,
        C2: EventContext<Payload = H::Payload>,
    {
        // Use the message's own span. An ambient middleware span must not
        // become the response's parent.
        let meta = message.request().map(|request| ResultDelivery {
            request,
            trace: message.span().context(),
        });
        let result = M::call(&self.handler, context.clone(), message, demand_type).await;
        match (result, meta) {
            (Ok(output), Some(meta)) => {
                let answer = self.frame(meta, Ok::<_, &Infallible>(&output));
                if hold_answer(&context, answer).is_err() {
                    DropReason::Stopped.record(self.route.peer_metrics());
                }
                Ok(output)
            }
            (Ok(output), None) => Ok(output),
            (Err(inner), meta) => Err(Responded { inner, meta }),
        }
    }
}

impl<E: ClassifyError> ClassifyError for Responded<E> {
    /// This delegation is what keeps every retry, defer, settlement and marker
    /// decision exactly what it was without the layer.
    fn classify_error(&self) -> ErrorCategory {
        self.inner.classify_error()
    }
}

impl<H, C, R> FallibleHandler for RespondHandler<H, C, R>
where
    H: FallibleHandler,
    H::Output: Sync + 'static,
    H::Error: Sync + 'static,
    C: Codec<Payload = H::Output>,
    R: ResponseRoute + PeerMetricSource,
{
    type Error = Responded<H::Error>;
    type Output = H::Output;
    type Payload = H::Payload;

    async fn on_message<C2>(
        &self,
        context: C2,
        message: ConsumerMessage<Self::Payload>,
        demand_type: DemandType,
    ) -> Result<Self::Output, Self::Error>
    where
        C2: EventContext<Payload = Self::Payload>,
    {
        self.handle::<OnMessage, _>(context, message, demand_type)
            .await
    }

    async fn on_excise<C2>(
        &self,
        context: C2,
        message: ConsumerMessage<()>,
        demand_type: DemandType,
    ) -> Result<Self::Output, Self::Error>
    where
        C2: EventContext<Payload = Self::Payload>,
    {
        self.handle::<OnExcise, _>(context, message, demand_type)
            .await
    }

    /// Forwards a timer without response metadata.
    ///
    /// A trigger has no headers, so this path cannot construct response
    /// metadata. A timer dispatch therefore cannot respond.
    ///
    /// A deferred message reload enters the defer layer through a timer. That
    /// layer dispatches the reloaded value as a message, so the reload
    /// responds.
    async fn on_timer<C2>(
        &self,
        context: C2,
        trigger: Trigger,
        demand_type: DemandType,
    ) -> Result<Self::Output, Self::Error>
    where
        C2: EventContext<Payload = Self::Payload>,
    {
        self.handler
            .on_timer(context, trigger, demand_type)
            .await
            .map_err(|inner| Responded { inner, meta: None })
    }

    /// Answers a final failure after the handler's own hook. Thus, the answer
    /// cannot report the failure before the handler applies it.
    async fn after_commit<C2>(&self, context: C2, result: Result<Self::Output, Self::Error>)
    where
        C2: EventContext<Payload = Self::Payload>,
    {
        let Err(Responded {
            inner,
            meta: Some(meta),
        }) = result
        else {
            let result = result.map_err(|failed| failed.inner);
            return self.handler.after_commit(context, result).await;
        };
        let answer = self.frame(meta, Err(&inner));
        self.handler.after_commit(context, Err(inner)).await;
        answer.deliver(&self.route, pending()).await;
    }

    /// Forwards a non-final invocation's result to the inner hook. Another
    /// invocation is coming for this event, so nothing is answered here.
    async fn after_abort<C2>(&self, context: C2, result: Result<Self::Output, Self::Error>)
    where
        C2: EventContext<Payload = Self::Payload>,
    {
        let result = result.map_err(|failed| failed.inner);
        self.handler.after_abort(context, result).await;
    }

    async fn shutdown(self) {
        self.handler.shutdown().await;
    }
}

impl<P, O, R> Outbox<P> for Answering<O, R>
where
    O: Outbox<P>,
    R: ResponseRoute + PeerMetricSource,
{
    type Error = O::Error;
    type SendError = O::SendError;

    fn hold(&self, topic: Topic, key: &str, payload: P) -> Result<Option<Record>, O::SendError> {
        self.outbox.hold(topic, key, payload)
    }

    fn excise(&self, topic: Topic, key: &str) -> Result<Record, BatchAccessError> {
        self.outbox.excise(topic, key)
    }

    fn sent(&self, id: u128) -> bool {
        self.outbox.sent(id)
    }

    fn send_timeout(&self) -> Option<Duration> {
        self.outbox.send_timeout()
    }

    fn enqueue<'a>(
        &'a self,
        record: &'a Record,
        span: &Span,
    ) -> Result<impl Future<Output = Result<(), O::Error>> + Send + 'a, EnqueueError<O::Error>>
    {
        self.outbox.enqueue(record, span)
    }

    fn stopped(&self) -> O::Error {
        self.outbox.stopped()
    }

    async fn answer(&self, answer: Answer, signal: CancelSignal<'_>) {
        answer.deliver(&self.route, signal.on_cancel()).await;
    }
}

/// The leaf `leaf` with a respond layer around its handler. The answers that
/// the layer holds go out through `route`, in the flushes of the leaf.
pub(crate) fn respond<C, R, H, T, O>(
    leaf: LeafHandler<H, T, O>,
    route: R,
    subsystem: SubsystemName,
) -> LeafHandler<RespondHandler<H, C, R>, T, Answering<O, R>>
where
    H: FallibleHandler,
    C: Codec<Payload = H::Output>,
    R: ResponseRoute + PeerMetricSource,
{
    let answers = route.clone();
    let handler = |handler| RespondHandler {
        handler,
        route,
        subsystem,
        codec: PhantomData,
    };
    leaf.map(handler, |outbox| Answering {
        outbox,
        route: answers,
    })
}
