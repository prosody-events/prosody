//! The context that the leaf gives to the handler.

use super::HoldError;
use super::effects::{Outbox, Record};
use crate::Topic;
use crate::consumer::event_context::{EventContext, StateAccessError, TerminationSignals};
use crate::consumer::middleware::RepinProof;
use crate::state::descriptor::{Registered, StateDescriptor};
use crate::state::session::LifecycleAccess;
use crate::state::session::sealed::StateLifecycle;
use crate::timers::datetime::CompactDateTime;
use crate::timers::{TimerChange, TimerType};
use opentelemetry::Context;
use tracing::Span;
use tracing_opentelemetry::OpenTelemetrySpanExt;

/// The context of a handler call. It holds the call's sends and application
/// timer calls until the end of the attempt, and it gives every other call to
/// its inner context.
///
/// A timer call holds while the attempt's handler call runs, and while the
/// context is not cancelled. Other timer calls, and every call from a hook or
/// a leaked task, write at once. A send from a hook or a leaked task fails
/// `Terminated`.
#[derive(Clone)]
pub struct Holding<C, O> {
    inner: C,
    outbox: O,
}

impl<C: EventContext, O> Holding<C, O> {
    /// The context of a handler call over `inner`, whose sends go to `outbox`.
    pub(crate) fn new(inner: C, outbox: O) -> Self {
        Self { inner, outbox }
    }

    /// Holds an application timer call: `change` applies it to the attempt's
    /// timer change. Returns `false` when the call writes at once.
    fn hold<F>(&self, timer_type: TimerType, change: F) -> bool
    where
        F: FnOnce(&mut TimerChange),
    {
        timer_type.is_application()
            && !self.inner.should_cancel()
            && self
                .inner
                .state(Registered::new(LifecycleAccess))
                .is_ok_and(|session| {
                    session
                        .holds()
                        .effects(|effects| change(&mut effects.timers))
                        .is_ok()
                })
    }

    /// Holds `record` in the attempt of this context.
    fn push(&self, record: Record) -> Result<(), HoldError> {
        self.inner
            .state(Registered::new(LifecycleAccess))
            .map_err(|_| HoldError::Terminated)?
            .holds()
            .effects(|effects| effects.sends.push(record))
    }
}

impl<C: EventContext, O: Outbox<C::Payload>> TerminationSignals for Holding<C, O> {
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

impl<C: EventContext, O: Outbox<C::Payload>> EventContext for Holding<C, O> {
    type Error = C::Error;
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

    async fn schedule(&self, time: CompactDateTime, timer_type: TimerType) -> Result<(), C::Error> {
        let context = call_context();
        if self.hold(timer_type, |timers| timers.schedule(time, context)) {
            return Ok(());
        }
        self.inner.schedule(time, timer_type).await
    }

    async fn clear_and_schedule(
        &self,
        time: CompactDateTime,
        timer_type: TimerType,
    ) -> Result<(), C::Error> {
        let context = call_context();
        if self.hold(timer_type, |timers| timers.replace(time, context)) {
            return Ok(());
        }
        self.inner.clear_and_schedule(time, timer_type).await
    }

    async fn unschedule(
        &self,
        time: CompactDateTime,
        timer_type: TimerType,
    ) -> Result<(), C::Error> {
        if self.hold(timer_type, |timers| timers.unschedule(time)) {
            return Ok(());
        }
        self.inner.unschedule(time, timer_type).await
    }

    async fn clear_scheduled(&self, timer_type: TimerType) -> Result<(), C::Error> {
        if self.hold(timer_type, TimerChange::clear) {
            return Ok(());
        }
        self.inner.clear_scheduled(timer_type).await
    }

    /// Reads the timers, then applies the held calls under the gate mutex.
    /// After the attempt ends, the read gives the timers as they are.
    fn scheduled(
        &self,
        timer_type: TimerType,
    ) -> impl Future<Output = Result<Vec<CompactDateTime>, C::Error>> + Send + 'static {
        let read = self.inner.scheduled(timer_type);
        let session = timer_type
            .is_application()
            .then(|| self.inner.state(Registered::new(LifecycleAccess)));
        async move {
            let mut times = read.await?;
            if let Some(Ok(session)) = session {
                let _closed = session
                    .holds()
                    .effects(|effects| effects.timers.read(&mut times));
            }
            Ok(times)
        }
    }

    fn apply_timers(
        &self,
        change: &TimerChange,
    ) -> impl Future<Output = Result<(), C::Error>> + Send {
        self.inner.apply_timers(change)
    }

    fn send(&self, topic: Topic, key: &str, payload: C::Payload) -> Result<(), O::SendError> {
        if let Some(record) = self.outbox.hold(topic, key, payload)? {
            self.push(record)?;
        }
        Ok(())
    }

    fn excise(&self, topic: Topic, key: &str) -> Result<(), HoldError> {
        self.push(self.outbox.excise(topic, key)?)
    }

    fn state<DESC>(
        &self,
        registered: Registered<DESC>,
    ) -> Result<DESC::Handle<C::State>, StateAccessError>
    where
        DESC: StateDescriptor,
    {
        self.inner.state(registered)
    }

    fn redispatch(&self, proof: RepinProof) -> Self {
        Self::new(self.inner.redispatch(proof), self.outbox.clone())
    }
}

/// The trace context of the current call.
fn call_context() -> Context {
    Span::current().context()
}
