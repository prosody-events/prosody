use super::*;
use crate::state::session::MarkerAccessExt;
use quanta::Mock;
use std::future::ready;
use std::marker::PhantomData;
use std::time::Duration;
use tokio::sync::TryAcquireError;

/// Test error carrying its classification. Display matches the per-file
/// originals (`test error (Transient)`) so no assertion text changes.
#[derive(Debug, PartialEq, Eq, Error)]
#[error("test error ({0:?})")]
pub struct TestError(pub ErrorCategory);

impl ClassifyError for TestError {
    fn classify_error(&self) -> ErrorCategory {
        self.0
    }
}

impl From<TryAcquireError> for TestError {
    fn from(_: TryAcquireError) -> Self {
        Self(ErrorCategory::Transient)
    }
}

/// An [`EventHandler`] that commits every event and records nothing.
///
/// Startup and lifecycle tests build a real consumer and deliver nothing to it.
/// This is the handler they give it.
#[derive(Clone)]
pub struct SilentHandler;

impl EventHandler for SilentHandler {
    type Payload = Value;

    async fn on_message<C>(
        &self,
        _context: C,
        message: UncommittedMessage<Value>,
        _demand_type: DemandType,
    ) where
        C: EventContext<Payload = Self::Payload>,
    {
        let (_, uncommitted) = message.into_inner();
        uncommitted.commit().await;
    }

    async fn on_excise<C>(
        &self,
        _context: C,
        message: UncommittedMessage<()>,
        _demand_type: DemandType,
    ) where
        C: EventContext<Payload = Self::Payload>,
    {
        message.commit().await;
    }

    async fn on_timer<C, T>(&self, _context: C, timer: T, _demand_type: DemandType)
    where
        C: EventContext<Payload = Self::Payload>,
        T: UncommittedTimer,
    {
        timer.commit().await;
    }

    async fn shutdown(self) {}
}

/// A hook firing recorded by [`ScriptedHandler`], projected onto
/// `ErrorCategory` so logs stay `Eq`-comparable.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ScriptedHook {
    /// `on_message`/`on_timer` was invoked with this demand type.
    Invoke(DemandType),
    /// `after_commit` fired with this result shape.
    AfterCommit(Result<(), ErrorCategory>),
    /// `after_abort` fired with this result shape.
    AfterAbort(Result<(), ErrorCategory>),
}

/// A scripted `FallibleHandler` double. It succeeds, fails a fixed sequence
/// then succeeds, or fails every call. It counts calls, records demand types
/// and hooks, and can request shutdown or advance a mock clock on each
/// invocation.
#[derive(Clone)]
pub struct ScriptedHandler {
    /// Remaining scripted failures, consumed front-first; empty ⇒ succeed.
    failures: Arc<Mutex<Vec<ErrorCategory>>>,
    /// When set, every call fails with this category — an explicit sticky
    /// failure, never a "long enough" sequence.
    sticky: Option<ErrorCategory>,
    calls: Arc<AtomicUsize>,
    excisions: Arc<AtomicUsize>,
    demand_types: Arc<Mutex<Vec<DemandType>>>,
    hooks: Arc<Mutex<Vec<ScriptedHook>>>,
    /// The send source of each timer call whose context has a session.
    send_sources: Arc<Mutex<Vec<Uuid>>>,
    /// When set, `request_shutdown()` fires on every invocation.
    shutdown_on_call: Option<MockEventContext>,
    /// When set, every invocation advances the mock clock by the duration.
    advance: Option<(Arc<Mock>, Duration)>,
}

impl ScriptedHandler {
    /// A handler that succeeds on every call.
    #[must_use]
    pub fn success() -> Self {
        Self {
            failures: Arc::default(),
            sticky: None,
            calls: Arc::default(),
            excisions: Arc::default(),
            demand_types: Arc::default(),
            hooks: Arc::default(),
            send_sources: Arc::default(),
            shutdown_on_call: None,
            advance: None,
        }
    }

    /// A handler that fails `failures` front-first, then succeeds.
    #[must_use]
    pub fn failing_then_success(failures: Vec<ErrorCategory>) -> Self {
        Self {
            failures: Arc::new(Mutex::new(failures)),
            ..Self::success()
        }
    }

    /// A handler that fails every call with `category`.
    #[must_use]
    pub fn always_failing(category: ErrorCategory) -> Self {
        Self {
            sticky: Some(category),
            ..Self::success()
        }
    }

    /// Fire `request_shutdown()` on `ctx` at every invocation.
    #[must_use]
    pub fn with_shutdown_on_call(mut self, ctx: MockEventContext) -> Self {
        self.shutdown_on_call = Some(ctx);
        self
    }

    /// Advance `mock` by `elapsed` at every invocation.
    #[must_use]
    pub fn with_clock_advance(mut self, mock: Arc<Mock>, elapsed: Duration) -> Self {
        self.advance = Some((mock, elapsed));
        self
    }

    /// How many times the handler was invoked.
    #[must_use]
    pub fn call_count(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    /// How many excise records the handler received.
    #[must_use]
    pub fn excision_count(&self) -> usize {
        self.excisions.load(Ordering::SeqCst)
    }

    /// The demand types the handler was invoked with, in order.
    #[must_use]
    pub fn recorded_demand_types(&self) -> Vec<DemandType> {
        self.demand_types.lock().clone()
    }

    /// The send source of each timer call, in order. See
    /// [`MarkerIdentity::send_source`](crate::state::session::sealed::MarkerIdentity::send_source).
    #[must_use]
    pub fn send_sources(&self) -> Vec<Uuid> {
        self.send_sources.lock().clone()
    }

    /// The hook firings recorded so far, in order.
    #[must_use]
    pub fn hook_events(&self) -> Vec<ScriptedHook> {
        self.hooks.lock().clone()
    }

    /// One invocation: count it, record the demand type and invoke hook, fire
    /// any scripted shutdown, then return the scripted result.
    fn dispatch(&self, demand_type: DemandType) -> Result<(), TestError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.demand_types.lock().push(demand_type);
        self.hooks.lock().push(ScriptedHook::Invoke(demand_type));
        if let Some(ctx) = &self.shutdown_on_call {
            ctx.request_shutdown();
        }
        if let Some((mock, elapsed)) = &self.advance {
            mock.increment(*elapsed);
        }
        if let Some(category) = self.sticky {
            return Err(TestError(category));
        }
        let mut failures = self.failures.lock();
        if failures.is_empty() {
            Ok(())
        } else {
            Err(TestError(failures.remove(0)))
        }
    }
}

impl FallibleHandler for ScriptedHandler {
    type Error = TestError;
    type Output = ();
    type Payload = Value;

    fn on_message<C>(
        &self,
        _context: C,
        _message: ConsumerMessage<Self::Payload>,
        demand_type: DemandType,
    ) -> impl Future<Output = Result<Self::Output, Self::Error>>
    where
        C: EventContext<Payload = Self::Payload>,
    {
        ready(self.dispatch(demand_type))
    }

    fn on_timer<C>(
        &self,
        context: C,
        _trigger: Trigger,
        demand_type: DemandType,
    ) -> impl Future<Output = Result<Self::Output, Self::Error>>
    where
        C: EventContext<Payload = Self::Payload>,
    {
        if let Ok(marker) = context.marker_identity() {
            self.send_sources.lock().push(marker.send_source());
        }
        ready(self.dispatch(demand_type))
    }

    async fn after_commit<C>(&self, _context: C, result: Result<Self::Output, Self::Error>)
    where
        C: EventContext<Payload = Self::Payload>,
    {
        self.hooks
            .lock()
            .push(ScriptedHook::AfterCommit(result.map_err(|TestError(c)| c)));
    }

    async fn after_abort<C>(&self, _context: C, result: Result<Self::Output, Self::Error>)
    where
        C: EventContext<Payload = Self::Payload>,
    {
        self.hooks
            .lock()
            .push(ScriptedHook::AfterAbort(result.map_err(|TestError(c)| c)));
    }

    async fn shutdown(self) {}

    fn on_excise<C>(
        &self,
        _context: C,
        _message: ConsumerMessage<()>,
        demand_type: DemandType,
    ) -> impl Future<Output = Result<Self::Output, Self::Error>>
    where
        C: EventContext<Payload = Self::Payload>,
    {
        self.excisions.fetch_add(1, Ordering::SeqCst);
        ready(self.dispatch(demand_type))
    }
}

impl SettlementHandler for ScriptedHandler {
    fn settlement(_result: Result<&Self::Output, &Self::Error>) -> Settlement {
        Settlement::Final
    }
}

/// A probe leaf that classifies every result `Bypassed`. A wrapper that
/// delegates keeps `Bypassed` in the classification tables. A wrapper that
/// hardcodes `Final` fails against it. `O` is its output, so a wrapper that
/// needs a leaf output can probe it too.
pub struct BypassedHandler<O = ()>(PhantomData<fn() -> O>);

impl<O> Clone for BypassedHandler<O> {
    fn clone(&self) -> Self {
        Self(PhantomData)
    }
}

impl<O: Default + Send + 'static> FallibleHandler for BypassedHandler<O> {
    type Error = TestError;
    type Output = O;
    type Payload = Value;

    fn on_excise<C>(
        &self,
        _context: C,
        _message: ConsumerMessage<()>,
        _demand_type: DemandType,
    ) -> impl Future<Output = Result<Self::Output, Self::Error>>
    where
        C: EventContext<Payload = Self::Payload>,
    {
        ready(Ok(O::default()))
    }

    fn on_message<C>(
        &self,
        _context: C,
        _message: ConsumerMessage<Self::Payload>,
        _demand_type: DemandType,
    ) -> impl Future<Output = Result<Self::Output, Self::Error>>
    where
        C: EventContext<Payload = Self::Payload>,
    {
        ready(Ok(O::default()))
    }

    fn on_timer<C>(
        &self,
        _context: C,
        _trigger: Trigger,
        _demand_type: DemandType,
    ) -> impl Future<Output = Result<Self::Output, Self::Error>>
    where
        C: EventContext<Payload = Self::Payload>,
    {
        ready(Ok(O::default()))
    }

    async fn shutdown(self) {}
}

impl<O: Default + Send + 'static> SettlementHandler for BypassedHandler<O> {
    fn settlement(_result: Result<&Self::Output, &Self::Error>) -> Settlement {
        Settlement::Bypassed
    }
}
