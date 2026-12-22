use super::*;

#[derive(Debug, Error)]
#[error("mock timer operation failed ({0:?})")]
pub struct MockTimerError(ErrorCategory);

impl ClassifyError for MockTimerError {
    fn classify_error(&self) -> ErrorCategory {
        self.0
    }
}

/// Unified mock context for middleware tests.
///
/// Uses `tokio::sync::watch` channels (matching production `TimerContext`)
/// to avoid race conditions between flag checks and async notifications.
#[derive(Educe)]
#[educe(Clone(bound(S: Clone)))]
pub struct MockEventContext<P = Value, S = UnavailableState<P>> {
    /// Partition/consumer shutdown signal (sender for mutations).
    shutdown_tx: Arc<watch::Sender<ShutdownPhase>>,
    /// Partition/consumer shutdown signal (receiver for queries).
    shutdown_rx: watch::Receiver<ShutdownPhase>,

    /// Message-level cancellation signal (sender for mutations).
    cancel_tx: Arc<watch::Sender<bool>>,
    /// Message-level cancellation signal (receiver for queries).
    cancel_rx: watch::Receiver<bool>,

    /// Durable timer rows the mock's timer ops maintain, so `scheduled`
    /// Shares the timer state that schedule and clear operations change.
    durable_timers: Arc<Mutex<Vec<(CompactDateTime, TimerType)>>>,

    /// Number of leading timer schedules that fail (with
    /// [`Self::timer_fail_category`]) before schedules start succeeding —
    /// tests schedule retries. Shared so a clone observes
    /// the same countdown.
    timer_fail_count: Arc<AtomicUsize>,

    /// The category the leading failures classify as.
    timer_fail_category: ErrorCategory,

    /// Whether a leading failure applies its write before it fails, as a
    /// write whose acknowledgment is lost does.
    timer_fail_applies: bool,

    /// Keyed-state session descriptor binds route to; defaults to the
    /// [`UnavailableState`] stub.
    session: S,

    /// Payload type pin ([`EventContext::Payload`]); defaults to
    /// `serde_json::Value` to match the default consumer codec.
    _payload: PhantomData<fn() -> P>,
}

impl<P> Default for MockEventContext<P>
where
    P: Clone + Send + Sync + 'static,
{
    fn default() -> Self {
        Self::new()
    }
}

impl<P> MockEventContext<P>
where
    P: Clone + Send + Sync + 'static,
{
    /// Create a new mock context with default state (no signals active,
    /// keyed state unavailable).
    #[must_use]
    pub fn new() -> Self {
        let (shutdown_tx, shutdown_rx) = watch::channel(ShutdownPhase::default());
        let (cancel_tx, cancel_rx) = watch::channel(false);
        Self {
            shutdown_tx: Arc::new(shutdown_tx),
            shutdown_rx,
            cancel_tx: Arc::new(cancel_tx),
            cancel_rx,
            durable_timers: Arc::new(Mutex::new(Vec::new())),
            timer_fail_count: Arc::new(AtomicUsize::new(0)),
            timer_fail_category: ErrorCategory::Permanent,
            timer_fail_applies: false,
            session: UnavailableState::new(),
            _payload: PhantomData,
        }
    }

    /// A context of another event on the same partition: it shares this
    /// context's shutdown signal, and has its own cancel signal, timers, and
    /// session.
    #[must_use]
    pub fn sibling(&self) -> Self {
        Self {
            shutdown_tx: self.shutdown_tx.clone(),
            shutdown_rx: self.shutdown_rx.clone(),
            ..Self::new()
        }
    }
}

impl<P, S> MockEventContext<P, S> {
    /// Replaces the keyed-state session descriptor binds route to.
    #[must_use]
    pub fn with_session<S2>(self, session: S2) -> MockEventContext<P, S2> {
        MockEventContext {
            shutdown_tx: self.shutdown_tx,
            shutdown_rx: self.shutdown_rx,
            cancel_tx: self.cancel_tx,
            cancel_rx: self.cancel_rx,
            durable_timers: self.durable_timers,
            timer_fail_count: self.timer_fail_count,
            timer_fail_category: self.timer_fail_category,
            timer_fail_applies: self.timer_fail_applies,
            session,
            _payload: PhantomData,
        }
    }

    /// The durable scheduled times of `timer_type` (what `scheduled` answers).
    #[must_use]
    pub fn durable_scheduled(&self, timer_type: TimerType) -> Vec<CompactDateTime> {
        self.durable_timers
            .lock()
            .iter()
            .filter(|(_, t)| *t == timer_type)
            .map(|(time, _)| *time)
            .collect()
    }

    /// Make the first `count` timer schedules fail with `category`, then
    /// succeed. The retry loop recovers after
    /// `count` retries. Run on a paused clock so the retry backoff advances
    /// instantly.
    #[must_use]
    pub fn with_timer_failures(self, count: usize, category: ErrorCategory) -> Self {
        Self {
            timer_fail_count: Arc::new(AtomicUsize::new(count)),
            timer_fail_category: category,
            ..self
        }
    }

    /// Make the first `count` timer schedules apply and then fail with
    /// `category`, as a write whose acknowledgment is lost does.
    #[must_use]
    pub fn with_lost_timer_acks(self, count: usize, category: ErrorCategory) -> Self {
        Self {
            timer_fail_applies: true,
            ..self.with_timer_failures(count, category)
        }
    }

    /// Start in shutdown state.
    ///
    /// Used for testing early-exit behavior in middleware.
    #[must_use]
    pub fn with_shutdown(self) -> Self {
        self.shutdown_tx.send_replace(ShutdownPhase::Cancelling);
        self
    }

    /// This context with its own shutdown signal, in shutdown. Other contexts
    /// keep their signal.
    #[must_use]
    pub fn in_shutdown(self) -> Self {
        let (shutdown_tx, shutdown_rx) = watch::channel(ShutdownPhase::Cancelling);
        Self {
            shutdown_tx: Arc::new(shutdown_tx),
            shutdown_rx,
            ..self
        }
    }

    /// Trigger partition/consumer shutdown signal.
    pub fn request_shutdown(&self) {
        self.shutdown_tx.send_replace(ShutdownPhase::Cancelling);
    }

    /// Trigger message-level cancellation signal.
    pub fn request_cancellation(&self) {
        self.cancel_tx.send_replace(true);
    }

    /// The result a schedule returns: a `with_timer_failures` failure (of the
    /// configured category) while the countdown is still positive (decrementing
    /// it), otherwise success.
    fn timer_result(&self) -> Result<(), MockTimerError> {
        // try_update fails (leaving 0) once the countdown is exhausted; while
        // positive it decrements and we inject one more failure.
        match self
            .timer_fail_count
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
        {
            Ok(_) => Err(MockTimerError(self.timer_fail_category)),
            Err(_) => Ok(()),
        }
    }
}

impl<P, S> TerminationSignals for MockEventContext<P, S> {
    fn is_shutdown(&self) -> bool {
        *self.shutdown_rx.borrow() >= ShutdownPhase::Cancelling
    }

    fn is_message_cancelled(&self) -> bool {
        *self.cancel_rx.borrow()
    }

    fn on_shutdown(&self) -> impl Future<Output = ()> + Send + 'static {
        let mut rx = self.shutdown_rx.clone();
        async move {
            let _ = rx.wait_for(|v| *v >= ShutdownPhase::Cancelling).await;
        }
    }

    fn on_message_cancelled(&self) -> impl Future<Output = ()> + Send + 'static {
        let mut rx = self.cancel_rx.clone();
        async move {
            let _ = rx.wait_for(|&v| v).await;
        }
    }
}

impl<P, S> EventContext for MockEventContext<P, S>
where
    P: Send + Sync + 'static,
    S: EventSession<Loader: MessageLoader<Payload = P>>,
{
    type Error = MockTimerError;
    type Payload = P;
    type SendError = BatchAccessError;
    type State = S;

    fn state<DESC>(&self, registered: Registered<DESC>) -> Result<DESC::Handle<S>, StateAccessError>
    where
        DESC: StateDescriptor,
    {
        registered.descriptor().bind(&self.session)
    }

    fn redispatch(&self, proof: DispatchProof) -> Self {
        // Copy each field, as `with_session` does, and redispatch the session.
        // A mock over `recording_session` redispatches the real
        // `KeyedStateSession`. The default `UnavailableState` makes a clone.
        Self {
            shutdown_tx: self.shutdown_tx.clone(),
            shutdown_rx: self.shutdown_rx.clone(),
            cancel_tx: self.cancel_tx.clone(),
            cancel_rx: self.cancel_rx.clone(),
            durable_timers: self.durable_timers.clone(),
            timer_fail_count: self.timer_fail_count.clone(),
            timer_fail_category: self.timer_fail_category,
            timer_fail_applies: self.timer_fail_applies,
            session: self.session.in_middleware(proof),
            _payload: PhantomData,
        }
    }

    fn should_cancel(&self) -> bool {
        *self.shutdown_rx.borrow() >= ShutdownPhase::Cancelling || *self.cancel_rx.borrow()
    }

    fn on_cancel(&self) -> impl Future<Output = ()> + Send + 'static {
        let mut shutdown_rx = self.shutdown_rx.clone();
        let mut cancel_rx = self.cancel_rx.clone();
        async move {
            tokio::select! {
                _ = shutdown_rx.wait_for(|v| *v >= ShutdownPhase::Cancelling) => {}
                _ = cancel_rx.wait_for(|&v| v) => {}
            }
        }
    }

    fn cancel(&self) {
        self.cancel_tx.send_replace(true);
    }

    fn uncancel(&self) {
        self.cancel_tx.send_replace(false);
    }

    fn schedule(
        &self,
        time: CompactDateTime,
        timer_type: TimerType,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send {
        let result = self.timer_result();
        if result.is_ok() || self.timer_fail_applies {
            self.durable_timers.lock().push((time, timer_type));
        }
        future::ready(result)
    }

    fn clear_and_schedule(
        &self,
        time: CompactDateTime,
        timer_type: TimerType,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send {
        let result = self.timer_result();
        if result.is_ok() || self.timer_fail_applies {
            // Type-scoped singleton overwrite, like the real store.
            let mut timers = self.durable_timers.lock();
            timers.retain(|(_, t)| *t != timer_type);
            timers.push((time, timer_type));
        }
        future::ready(result)
    }

    fn unschedule(
        &self,
        time: CompactDateTime,
        timer_type: TimerType,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send {
        self.durable_timers
            .lock()
            .retain(|entry| *entry != (time, timer_type));
        future::ready(Ok(()))
    }

    fn clear_scheduled(
        &self,
        timer_type: TimerType,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send {
        self.durable_timers.lock().retain(|(_, t)| *t != timer_type);
        future::ready(Ok(()))
    }

    fn scheduled(
        &self,
        timer_type: TimerType,
    ) -> impl Future<Output = Result<Vec<CompactDateTime>, Self::Error>> + Send + 'static {
        future::ready(Ok(self.durable_scheduled(timer_type)))
    }
}

/// Test-only access to the full settlement session of an event. Tests that
/// drive `stage_attempt` and `get` through the event's own session use this binder.
pub trait TestLifecycleAccess: EventContext {
    /// Binds the event's session through [`LifecycleAccess`], returning it so
    /// the test drives the sealed lifecycle. Fails only when the context is
    /// terminated.
    fn test_lifecycle(&self) -> Result<Self::State, StateAccessError> {
        self.state(Registered::new(LifecycleAccess))
    }
}

impl<C: EventContext> TestLifecycleAccess for C {}
