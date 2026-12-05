//! Error logging middleware.
//!
//! Logs handler failures based on [`ErrorCategory`] classification while
//! preserving the original error flow verbatim. This middleware is a pure
//! pass-through: it observes outcomes and emits log records, but it never
//! changes the dispatch result or the apply-hook outcome that downstream
//! layers see.
//!
//! Each failure is logged exactly once, from the after-dispatch error hooks
//! ([`FallibleEventHandler::on_message_error`] /
//! [`FallibleEventHandler::on_timer_error`]) — the
//! dispatch path itself is pure delegation. Those hooks fire only when this
//! middleware terminates the chain, so `LogMiddleware` is meaningful only as
//! the **outermost (terminal) layer**; composing it under another middleware
//! silently disables its logging.
//!
//! **Apply Hooks:**
//!
//! `after_commit` and `after_abort` are forwarded verbatim to the inner
//! handler. Logging is observability only and does not influence whether a
//! dispatch is final (`after_commit`) or will be retried (`after_abort`),
//! so this middleware participates in the apply-hook contract by simply
//! relaying the framework's choice without alteration. The inner is invoked
//! at most once per call; per-invocation invariant trivially upheld.
//!
//! # Error Classification (observability)
//!
//! These categories drive the *log severity and wording* only. They do not
//! make any commitment about whether the work will be retried or discarded;
//! that decision is owned by downstream durability/retry layers.
//!
//! - **Transient errors**: Logged as errors with context for retry analysis
//! - **Permanent errors**: Logged as errors indicating business logic issues
//! - **Terminal errors**: Logged as errors indicating system failures
//!
//! # Usage
//!
//! Position as the **outermost** layer for complete error visibility; composing
//! it under another middleware silently disables its logging (see above). See
//! the [module docs](crate::consumer::middleware) for a worked composition
//! example.
//!
//! [`ErrorCategory`]: crate::consumer::middleware::ErrorCategory

use tracing::{debug, error};

use crate::consumer::DemandType;
use crate::consumer::HandlerProvider;
use crate::consumer::event_context::EventContext;
use crate::consumer::message::ConsumerMessage;
use crate::consumer::middleware::run::{Ran, RunHandler, RunMessages};
use crate::consumer::middleware::{
    ClassifyError, ErrorCategory, FallibleEventHandler, FallibleHandler, FallibleHandlerProvider,
    HandlerMiddleware, Settlement, SettlementHandler,
};
use crate::error::RetryAlert;
use crate::timers::Trigger;
use crate::{Partition, Topic};

/// Middleware that logs failures during message processing.
#[derive(Clone, Copy, Debug, Default)]
pub struct LogMiddleware;

impl LogMiddleware {
    /// Creates a new `LogMiddleware`.
    #[must_use]
    pub fn new() -> Self {
        Self
    }
}

/// A provider that logs failures during message processing.
#[derive(Clone, Debug)]
pub struct LogProvider<T> {
    provider: T,
}

/// A handler that logs failures during message processing.
///
/// Wraps another handler and adds logging capabilities while preserving the
/// original error handling behavior.
#[derive(Clone, Debug)]
pub struct LogHandler<T> {
    handler: T,
}

impl<P: Send + Sync + 'static> HandlerMiddleware<P> for LogMiddleware {
    type Provider<T>
        = LogProvider<T>
    where
        T: FallibleHandlerProvider,
        T::Handler: FallibleHandler<Payload = P>;

    fn with_provider<T>(&self, provider: T) -> Self::Provider<T>
    where
        T: FallibleHandlerProvider,
        T::Handler: FallibleHandler<Payload = P>,
    {
        LogProvider { provider }
    }
}

impl<T> FallibleHandlerProvider for LogProvider<T>
where
    T: FallibleHandlerProvider,
{
    type Handler = LogHandler<T::Handler>;

    fn handler_for_partition(&self, topic: Topic, partition: Partition) -> Self::Handler {
        LogHandler {
            handler: self.provider.handler_for_partition(topic, partition),
        }
    }
}

impl<T> HandlerProvider for LogProvider<T>
where
    T: FallibleHandlerProvider,
    T::Handler: SettlementHandler,
{
    type Handler = LogHandler<T::Handler>;

    fn handler_for_partition(&self, topic: Topic, partition: Partition) -> Self::Handler {
        LogHandler {
            handler: self.provider.handler_for_partition(topic, partition),
        }
    }
}

impl<T> FallibleHandler for LogHandler<T>
where
    T: FallibleHandler,
{
    type Error = T::Error;
    type Output = T::Output;
    type Payload = T::Payload;

    async fn on_message<C>(
        &self,
        context: C,
        message: ConsumerMessage<Self::Payload>,
        demand_type: DemandType,
    ) -> Result<Self::Output, Self::Error>
    where
        C: EventContext<Payload = Self::Payload>,
    {
        self.handler.on_message(context, message, demand_type).await
    }

    fn on_excise<C>(
        &self,
        context: C,
        message: ConsumerMessage<()>,
        demand_type: DemandType,
    ) -> impl Future<Output = Result<Self::Output, Self::Error>> + Send
    where
        C: EventContext<Payload = Self::Payload>,
    {
        self.handler.on_excise(context, message, demand_type)
    }

    async fn on_timer<C>(
        &self,
        context: C,
        trigger: Trigger,
        demand_type: DemandType,
    ) -> Result<Self::Output, Self::Error>
    where
        C: EventContext<Payload = Self::Payload>,
    {
        self.handler.on_timer(context, trigger, demand_type).await
    }

    /// Pass-through forwarder for the final-dispatch apply hook.
    ///
    /// Logging cannot change whether a dispatch is final, so this method
    /// forwards the framework's `after_commit` call to the inner handler
    /// verbatim. The inner handler observes exactly the `(context, result)`
    /// the framework chose to commit on.
    async fn after_commit<C>(&self, context: C, result: Result<Self::Output, Self::Error>)
    where
        C: EventContext<Payload = Self::Payload>,
    {
        self.handler.after_commit(context, result).await;
    }

    /// Pass-through forwarder for the non-final apply hook.
    ///
    /// Logging cannot change whether a retry is coming, so this method
    /// forwards the framework's `after_abort` call to the inner handler
    /// verbatim. The inner handler observes exactly the `(context, result)`
    /// the framework chose to abort on, with the same retry semantics it
    /// would see without this middleware in the stack.
    async fn after_abort<C>(&self, context: C, result: Result<Self::Output, Self::Error>)
    where
        C: EventContext<Payload = Self::Payload>,
    {
        self.handler.after_abort(context, result).await;
    }

    async fn shutdown(self) {
        debug!("shutting down log handler");

        // No log-specific state to clean up (logging is stateless)
        // Cascade shutdown to the inner handler
        self.handler.shutdown().await;
    }
}

/// A run passes through. A failed run splits, and each message then logs its
/// own failure alone. The dispatch of the run logs a run that a terminal
/// error abandons.
impl<T> RunHandler for LogHandler<T>
where
    T: RunHandler,
{
    fn on_run<C>(
        &self,
        context: C,
        run: &RunMessages<Self::Payload>,
    ) -> impl Future<Output = Ran<Self::Output, Self::Error>> + Send
    where
        C: EventContext<Payload = Self::Payload>,
    {
        self.handler.on_run(context, run)
    }

    fn abort_alert(&self) -> Option<&RetryAlert> {
        self.handler.abort_alert()
    }
}

impl<T> SettlementHandler for LogHandler<T>
where
    T: SettlementHandler,
{
    /// Pass-through: logging adds no Output or error variants of its own.
    fn settlement(result: Result<&Self::Output, &Self::Error>) -> Settlement {
        T::settlement(result)
    }
}

impl<T> FallibleEventHandler for LogHandler<T>
where
    T: FallibleHandler,
{
    // NOTE on log-message wording:
    //
    // The trailing phrases ("discarding message", "discarding timer",
    // "aborting processing") describe what *this dispatch attempt* did with
    // the error and are intentionally preserved as stable observability
    // strings (operators grep for them). Under the apply-hook contract they
    // are NOT a claim that the logical event is permanently dropped: a
    // Transient failure observed here typically results in `after_abort` and
    // a subsequent retry through this consumer. Only the durability boundary
    // decides whether a message is truly discarded; the messages below are
    // accurate as per-attempt observability and should be read accordingly.
    fn on_message_error(&self, error: &Self::Error) {
        match error.classify_error() {
            ErrorCategory::Transient => {
                error!("transient error occurred during processing: {error:#}; discarding message");
            }
            ErrorCategory::Permanent => {
                error!("permanent error occurred during processing: {error:#}; discarding message");
            }
            ErrorCategory::Terminal => {
                error!("terminal error occurred during processing: {error:#}; aborting processing");
            }
        }
    }

    fn on_timer_error(&self, error: &Self::Error) {
        match error.classify_error() {
            ErrorCategory::Transient => {
                error!("transient error occurred during processing: {error:#}; discarding timer");
            }
            ErrorCategory::Permanent => {
                error!("permanent error occurred during processing: {error:#}; discarding timer");
            }
            ErrorCategory::Terminal => {
                error!("terminal error occurred during processing: {error:#}; aborting processing");
            }
        }
    }
}
