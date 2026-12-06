use super::*;
use crate::batch::in_lane;
use crate::consumer::message::ConsumerMessage;
use crate::consumer::middleware::tests::test_support::{
    MockEventContext, create_test_message, create_test_trigger,
};
use crate::consumer::partition::run_messages;
use crate::error::{ClassifyError, ErrorCategory};
use crate::state::descriptor::Registered;
use crate::state::session::LifecycleAccess;
use crate::state::session::sealed::StateLifecycle;
use serde_json::Value;
use std::error::Error;
use std::fmt::{Display, Formatter, Result as FmtResult};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;
use tokio::time::sleep;

#[derive(Debug, Clone)]
struct TestError(&'static str);

impl Display for TestError {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        write!(f, "test error: {}", self.0)
    }
}

impl Error for TestError {}

impl ClassifyError for TestError {
    fn classify_error(&self) -> ErrorCategory {
        ErrorCategory::Transient
    }
}

/// Mock handler with configurable behavior including delay.
#[derive(Clone)]
struct MockHandler {
    call_count: Arc<AtomicUsize>,
    delay: Option<Duration>,
    result: Result<(), TestError>,
    /// Records whether the handler observed cancellation during execution.
    observed_cancellation: Arc<AtomicBool>,
    /// Whether the delay is a wait on a batch lane.
    lane: bool,
}

impl MockHandler {
    fn success() -> Self {
        Self {
            call_count: Arc::new(AtomicUsize::new(0)),
            delay: None,
            result: Ok(()),
            observed_cancellation: Arc::new(AtomicBool::new(false)),
            lane: false,
        }
    }

    fn with_delay(delay: Duration) -> Self {
        Self {
            call_count: Arc::new(AtomicUsize::new(0)),
            delay: Some(delay),
            result: Ok(()),
            observed_cancellation: Arc::new(AtomicBool::new(false)),
            lane: false,
        }
    }

    fn failing() -> Self {
        Self {
            call_count: Arc::new(AtomicUsize::new(0)),
            delay: None,
            result: Err(TestError("handler failed")),
            observed_cancellation: Arc::new(AtomicBool::new(false)),
            lane: false,
        }
    }

    fn call_count(&self) -> usize {
        self.call_count.load(Ordering::Relaxed)
    }

    fn observed_cancellation(&self) -> bool {
        self.observed_cancellation.load(Ordering::Relaxed)
    }

    /// Shared dispatch body: optional delay raced against cancellation, then
    /// the scripted result. The delay is a lane wait when `lane` is set.
    async fn run<C>(&self, context: C) -> Result<(), TestError>
    where
        C: EventContext<Payload = Value>,
    {
        self.call_count.fetch_add(1, Ordering::Relaxed);
        let Some(delay) = self.delay else {
            return self.result.clone();
        };
        // Wait for delay or cancellation, whichever comes first.
        let wait = async {
            select! {
                () = sleep(delay) => self.result.clone(),
                () = context.on_cancel() => {
                    self.observed_cancellation.store(true, Ordering::Relaxed);
                    Err(TestError("cancelled"))
                }
            }
        };
        if self.lane {
            in_lane(&context, wait).await
        } else {
            wait.await
        }
    }
}

impl FallibleHandler for MockHandler {
    type Error = TestError;
    type Output = ();
    type Payload = Value;

    async fn on_excise<C>(
        &self,
        context: C,
        _message: ConsumerMessage<()>,
        _demand_type: DemandType,
    ) -> Result<Self::Output, Self::Error>
    where
        C: EventContext<Payload = Self::Payload>,
    {
        self.run(context).await
    }

    async fn on_message<C>(
        &self,
        context: C,
        _message: ConsumerMessage<Self::Payload>,
        _demand_type: DemandType,
    ) -> Result<Self::Output, Self::Error>
    where
        C: EventContext<Payload = Self::Payload>,
    {
        self.run(context).await
    }

    async fn on_timer<C>(
        &self,
        context: C,
        _trigger: Trigger,
        _demand_type: DemandType,
    ) -> Result<Self::Output, Self::Error>
    where
        C: EventContext<Payload = Self::Payload>,
    {
        self.run(context).await
    }

    async fn shutdown(self) {}
}

impl SettlementHandler for MockHandler {
    fn settlement(_result: Result<&(), &TestError>) -> Settlement {
        Settlement::Final
    }
}

impl RunCall for MockHandler {
    async fn call<C>(&self, context: C, _message: ConsumerMessage<Value>) -> Result<(), TestError>
    where
        C: EventContext<Payload = Value>,
    {
        self.run(context).await
    }

    async fn end<C>(
        &self,
        context: C,
        _run: &RunMessages<Value>,
        _ran: usize,
        _first: (),
    ) -> Result<(), TestError>
    where
        C: EventContext<Payload = Value>,
    {
        self.run(context).await
    }

    async fn abort<C>(&self, _context: C)
    where
        C: EventContext<Payload = Value>,
    {
    }

    fn clear<C: EventContext>(&self, _context: &C) {}
}

/// The end of a run gets what is left of the handler timeout after its calls.
/// An end that overruns that allowance gets the cancel signal at once.
#[tokio::test(start_paused = true)]
async fn run_end_gets_the_rest_of_the_timeout() -> color_eyre::Result<()> {
    let timeout = Duration::from_millis(10);
    let spent = Duration::from_millis(3);
    let context = MockEventContext::new();
    context
        .state(Registered::new(LifecycleAccess))?
        .holds()
        .run_gate()
        .open_run();
    let call = TimeoutHandler {
        handler: MockHandler::with_delay(spent),
        timeout,
    };
    call.call(context.clone(), create_test_message()?).await?;

    let handler = MockHandler::with_delay(timeout * 100);
    let end = TimeoutHandler {
        handler: handler.clone(),
        timeout,
    };
    let start = Instant::now();
    let result = end.end(context, &run_messages(2).await?, 1, ()).await;

    assert!(result.is_err(), "the end ended in {result:?}");
    assert!(handler.observed_cancellation());
    assert_eq!(start.elapsed(), timeout.saturating_sub(spent));
    Ok(())
}

#[tokio::test]
async fn handler_completes_before_timeout_returns_ok() -> color_eyre::Result<()> {
    let handler = MockHandler::success();
    let timeout_handler = TimeoutHandler {
        handler: handler.clone(),
        timeout: Duration::from_secs(10),
    };
    let context = MockEventContext::new();
    let message = create_test_message()?;

    let result = timeout_handler
        .on_message(context, message, DemandType::Normal)
        .await;

    assert!(result.is_ok());
    assert_eq!(handler.call_count(), 1);
    Ok(())
}

#[tokio::test]
async fn handler_completes_before_timeout_returns_handler_error() -> color_eyre::Result<()> {
    let handler = MockHandler::failing();
    let timeout_handler = TimeoutHandler {
        handler: handler.clone(),
        timeout: Duration::from_secs(10),
    };
    let context = MockEventContext::new();
    let message = create_test_message()?;

    let result = timeout_handler
        .on_message(context, message, DemandType::Normal)
        .await;

    assert!(result.is_err());
    assert_eq!(handler.call_count(), 1);
    Ok(())
}

#[tokio::test]
async fn handler_exceeds_timeout_signals_cancellation_and_then_uncancels() -> color_eyre::Result<()>
{
    // Handler takes 100ms but timeout is 10ms
    // After timeout, cancellation is signaled and we wait for handler
    let handler = MockHandler::with_delay(Duration::from_millis(100));
    let timeout_handler = TimeoutHandler {
        handler: handler.clone(),
        timeout: Duration::from_millis(10),
    };
    let context = MockEventContext::new();
    let message = create_test_message()?;

    let result = timeout_handler
        .on_message(context.clone(), message, DemandType::Normal)
        .await;

    // Handler should return error after seeing cancellation
    assert!(result.is_err());
    // Handler was invoked and responded to cancellation
    assert_eq!(handler.call_count(), 1);
    // Handler observed the cancellation signal during execution
    assert!(handler.observed_cancellation());
    // Cancellation flag should be reset after operation completes
    assert!(!context.should_cancel());
    Ok(())
}

/// Lane time does not count against the timeout: a handler that waits on a
/// batch lane for twice the timeout is never cancelled.
#[tokio::test(start_paused = true)]
async fn lane_wait_never_times_out() -> color_eyre::Result<()> {
    let timeout = Duration::from_millis(10);
    let handler = MockHandler {
        lane: true,
        ..MockHandler::with_delay(timeout * 2)
    };
    let timeout_handler = TimeoutHandler {
        handler: handler.clone(),
        timeout,
    };
    let message = create_test_message()?;

    let result = timeout_handler
        .on_message(MockEventContext::new(), message, DemandType::Normal)
        .await;

    assert!(result.is_ok(), "the lane wait ended in {result:?}");
    assert!(!handler.observed_cancellation());
    Ok(())
}

/// A timeout past the range of the clock never fires.
#[tokio::test(start_paused = true)]
async fn unbounded_timeout_never_fires() -> color_eyre::Result<()> {
    let handler = MockHandler::with_delay(Duration::from_secs(3600));
    let timeout_handler = TimeoutHandler {
        handler: handler.clone(),
        timeout: Duration::MAX,
    };
    let message = create_test_message()?;

    let result = timeout_handler
        .on_message(MockEventContext::new(), message, DemandType::Normal)
        .await;

    assert!(result.is_ok(), "the handler ended in {result:?}");
    assert!(!handler.observed_cancellation());
    Ok(())
}

#[tokio::test]
async fn timer_handler_completes_before_timeout_returns_ok() {
    let handler = MockHandler::success();
    let timeout_handler = TimeoutHandler {
        handler: handler.clone(),
        timeout: Duration::from_secs(10),
    };
    let context = MockEventContext::new();
    let trigger = create_test_trigger();

    let result = timeout_handler
        .on_timer(context, trigger, DemandType::Normal)
        .await;

    assert!(result.is_ok());
    assert_eq!(handler.call_count(), 1);
}

#[tokio::test]
async fn timer_handler_exceeds_timeout_signals_cancellation_and_then_uncancels() {
    // Timer handler takes 100ms but timeout is 10ms
    let handler = MockHandler::with_delay(Duration::from_millis(100));
    let timeout_handler = TimeoutHandler {
        handler: handler.clone(),
        timeout: Duration::from_millis(10),
    };
    let context = MockEventContext::new();
    let trigger = create_test_trigger();

    let result = timeout_handler
        .on_timer(context.clone(), trigger, DemandType::Normal)
        .await;

    // Handler should return error after seeing cancellation
    assert!(result.is_err());
    assert_eq!(handler.call_count(), 1);
    // Handler observed the cancellation signal during execution
    assert!(handler.observed_cancellation());
    // Cancellation flag should be reset after operation completes
    assert!(!context.should_cancel());
}

#[tokio::test]
async fn timer_handler_error_passed_through() {
    let handler = MockHandler::failing();
    let timeout_handler = TimeoutHandler {
        handler: handler.clone(),
        timeout: Duration::from_secs(10),
    };
    let context = MockEventContext::new();
    let trigger = create_test_trigger();

    let result = timeout_handler
        .on_timer(context, trigger, DemandType::Normal)
        .await;

    assert!(result.is_err());
    assert_eq!(handler.call_count(), 1);
}
