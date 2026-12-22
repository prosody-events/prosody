//! The context that the leaf gives to the handler.

use super::BatchAccessError;
use super::gate::CallScope;
use super::held::{HeldWork, Outbox, Record};
use crate::Topic;
use crate::consumer::event_context::{EventContext, StateAccessError, TerminationSignals};
use crate::consumer::middleware::DispatchProof;
use crate::coordinator::Transactional;
use crate::error::{ClassifyError, ErrorCategory};
use crate::state::descriptor::{Registered, StateDescriptor};
use crate::state::session::sealed::StateLifecycle;
use crate::state::session::{LifecycleAccess, MarkerAccessExt};
use crate::timers::datetime::CompactDateTime;
use crate::timers::{TimerChange, TimerType};
use opentelemetry::Context;
use thiserror::Error;
use tracing::Span;
use tracing_opentelemetry::OpenTelemetrySpanExt;

/// The context of a handler call. It holds the call's sends and application
/// timer calls until a commit or the end of the attempt. The context passes
/// every other call to its inner context. Its session carries the scope of
/// its call, so the respond layer holds the answer of the call through it.
///
/// The context holds an application timer call while the attempt's handler
/// call runs. A timer call on a cancelled context goes to the inner context.
/// Other timer types and hooks write immediately. A retained handler
/// context cannot write an application timer after its call returns.
#[derive(Clone)]
pub struct HoldingContext<C, O> {
    inner: C,
    outbox: O,
    /// `Some` during a handler call: the handles of this context work only
    /// during that call. `None` in a hook or for a context without a session:
    /// the handles keep the scope of the inner context.
    call: Option<CallScope>,
}

impl<C: EventContext, O> HoldingContext<C, O> {
    /// The context over `inner`, whose sends go to `outbox`.
    pub(crate) fn new(inner: C, outbox: O, call: Option<CallScope>) -> Self {
        Self {
            inner,
            outbox,
            call,
        }
    }

    /// The session of this context, with the scope of its call.
    fn session(&self) -> Result<C::State, StateAccessError> {
        let session = self.inner.state(Registered::new(LifecycleAccess))?;
        Ok(match self.call {
            Some(call) => session.in_call(call),
            None => session,
        })
    }

    /// Holds an application timer call: `change` applies it to the held
    /// timer changes. Returns `false` when the call writes immediately.
    fn hold<F>(&self, timer_type: TimerType, change: F) -> Result<bool, TimerError<C::Error>>
    where
        F: FnOnce(&mut TimerChange),
    {
        if !timer_type.is_application() || self.call.is_none() {
            return Ok(false);
        }
        if self.inner.should_cancel() {
            return Err(TimerError::Cancelled);
        }
        self.held(|held| held.hold_timer(change))?;
        Ok(true)
    }

    fn schedule_context(&self, timers: &TimerChange, time: CompactDateTime) -> Context {
        if let Some(context) = timers.scheduled_context(time)
            && self
                .inner
                .marker_identity()
                .is_ok_and(|marker| marker.reload_time() == Some(time))
        {
            return context.clone();
        }
        Span::current().context()
    }

    /// Changes the held work of the attempt of this context with `change`.
    fn held<R>(&self, change: impl FnOnce(&mut HeldWork) -> R) -> Result<R, BatchAccessError> {
        self.session()
            .map_err(|_| BatchAccessError::Terminated)?
            .attempt_view()
            .held_work(change)
    }

    /// Holds `record` in the attempt of this context. A partition that sends
    /// transactionally measures it now, and checks the limit of the call. See
    /// [`HeldWork::push`].
    fn push(&self, record: Record) -> Result<(), BatchAccessError>
    where
        O: Outbox<C::Payload>,
    {
        let session = self.session().map_err(|_| BatchAccessError::Terminated)?;
        let limit = (session.transactional().call_limit())
            .map(|limit| (limit, record.bytes(self.outbox.source_system())));
        session
            .attempt_view()
            .held_work(|held| held.push(record, limit))?
    }
}

impl<C: TerminationSignals, O> TerminationSignals for HoldingContext<C, O> {
    fn is_shutdown(&self) -> bool {
        self.inner.is_shutdown()
    }

    fn is_message_cancelled(&self) -> bool {
        self.inner.is_message_cancelled()
    }

    fn on_shutdown(&self) -> impl Future<Output = ()> + Send + 'static {
        self.inner.on_shutdown()
    }

    fn on_message_cancelled(&self) -> impl Future<Output = ()> + Send + 'static {
        self.inner.on_message_cancelled()
    }
}

impl<C: EventContext, O: Outbox<C::Payload>> EventContext for HoldingContext<C, O> {
    type Error = TimerError<C::Error>;
    type Payload = C::Payload;
    type SendError = O::SendError;
    type State = C::State;

    fn should_cancel(&self) -> bool {
        self.inner.should_cancel()
    }

    fn on_cancel(&self) -> impl Future<Output = ()> + Send + 'static {
        self.inner.on_cancel()
    }

    fn cancel(&self) {
        self.inner.cancel();
    }

    fn uncancel(&self) {
        self.inner.uncancel();
    }

    async fn schedule(
        &self,
        time: CompactDateTime,
        timer_type: TimerType,
    ) -> Result<(), Self::Error> {
        if self.hold(timer_type, |timers| {
            timers.schedule(time, self.schedule_context(timers, time));
        })? {
            return Ok(());
        }
        self.inner
            .schedule(time, timer_type)
            .await
            .map_err(TimerError::Inner)
    }

    async fn clear_and_schedule(
        &self,
        time: CompactDateTime,
        timer_type: TimerType,
    ) -> Result<(), Self::Error> {
        if self.hold(timer_type, |timers| {
            timers.clear_and_schedule(time, self.schedule_context(timers, time));
        })? {
            return Ok(());
        }
        self.inner
            .clear_and_schedule(time, timer_type)
            .await
            .map_err(TimerError::Inner)
    }

    async fn unschedule(
        &self,
        time: CompactDateTime,
        timer_type: TimerType,
    ) -> Result<(), Self::Error> {
        if self.hold(timer_type, |timers| timers.unschedule(time))? {
            return Ok(());
        }
        self.inner
            .unschedule(time, timer_type)
            .await
            .map_err(TimerError::Inner)
    }

    async fn clear_scheduled(&self, timer_type: TimerType) -> Result<(), Self::Error> {
        if self.hold(timer_type, TimerChange::clear)? {
            return Ok(());
        }
        self.inner
            .clear_scheduled(timer_type)
            .await
            .map_err(TimerError::Inner)
    }

    /// Reads the timers, then applies every held call of the attempt under
    /// the gate mutex. Outside a live handler call, the read gives the timers
    /// as they are.
    fn scheduled(
        &self,
        timer_type: TimerType,
    ) -> impl Future<Output = Result<Vec<CompactDateTime>, Self::Error>> + Send + 'static {
        let read = self.inner.scheduled(timer_type);
        let session = timer_type.is_application().then(|| self.session());
        async move {
            let mut times = read.await.map_err(TimerError::Inner)?;
            if let Some(Ok(session)) = session {
                let _closed = session
                    .attempt_view()
                    .held_work(|held| held.read(&mut times));
            }
            Ok(times)
        }
    }

    async fn apply_timers(&self, change: &TimerChange) -> Result<(), Self::Error> {
        self.inner
            .apply_timers(change)
            .await
            .map_err(TimerError::Inner)
    }

    fn send(&self, topic: Topic, key: &str, payload: C::Payload) -> Result<(), O::SendError> {
        let sender = self.held(|held| held.next_sender(topic, key))??;
        let record = self.outbox.hold(topic, key, sender, payload)?;
        Ok(self.push(record)?)
    }

    fn excise(&self, topic: Topic, key: &str) -> Result<(), BatchAccessError> {
        let sender = self.held(|held| held.next_sender(topic, key))??;
        let record = self.outbox.excise(topic, key, sender)?;
        self.push(record)
    }

    fn state<DESC>(
        &self,
        registered: Registered<DESC>,
    ) -> Result<DESC::Handle<C::State>, StateAccessError>
    where
        DESC: StateDescriptor,
    {
        registered.descriptor().bind(&self.session()?)
    }

    fn redispatch(&self, proof: DispatchProof) -> Self {
        Self::new(self.inner.redispatch(proof), self.outbox.clone(), self.call)
    }
}

/// A timer call can fail at the attempt gate or at the timer store.
#[derive(Debug, Error)]
pub enum TimerError<E> {
    /// The handler received a cancellation before the request.
    #[error("the handler cancelled the timer request")]
    Cancelled,
    /// The call no longer owns the attempt.
    #[error(transparent)]
    Access(#[from] BatchAccessError),
    /// A direct operation failed.
    #[error(transparent)]
    Inner(E),
}

impl<E: ClassifyError> ClassifyError for TimerError<E> {
    fn classify_error(&self) -> ErrorCategory {
        match self {
            Self::Cancelled => ErrorCategory::Transient,
            Self::Access(error) => error.classify_error(),
            Self::Inner(error) => error.classify_error(),
        }
    }
}
