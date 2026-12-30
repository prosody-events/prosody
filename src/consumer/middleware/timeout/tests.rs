use super::*;
use crate::batch::CallDiscarded;
use crate::batch::tests::in_phases;
use crate::batch::tests::signal::spin;
use crate::consumer::message::{ConsumerMessage, ConsumerRecord};
use crate::consumer::middleware::run::RunIds;
use crate::consumer::middleware::tests::test_support::{
    MockEventContext, create_test_message, create_test_trigger, paused,
};
use crate::consumer::partition::run_records;
use crate::error::{ClassifyError, ErrorCategory};
use crate::state::descriptor::Registered;
use crate::state::session::LifecycleAccess;
use crate::state::session::sealed::StateLifecycle;
use crate::test_util::capture_events;
use color_eyre::eyre::ensure;
use quickcheck::QuickCheck;
use serde_json::Value;
use std::error::Error;
use std::fmt::{Display, Formatter, Result as FmtResult};
use std::future::ready;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;
use tracing::Level;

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
    /// Whether the delay comes after the handler call returned, in the
    /// phases of the attempt.
    phases: bool,
}

impl MockHandler {
    fn success() -> Self {
        Self {
            call_count: Arc::default(),
            delay: None,
            result: Ok(()),
            observed_cancellation: Arc::default(),
            phases: false,
        }
    }

    fn with_delay(delay: Duration) -> Self {
        Self {
            delay: Some(delay),
            ..Self::success()
        }
    }

    fn call_count(&self) -> usize {
        self.call_count.load(Ordering::Relaxed)
    }

    fn observed_cancellation(&self) -> bool {
        self.observed_cancellation.load(Ordering::Relaxed)
    }

    /// Shared dispatch body: optional delay raced against cancellation, then
    /// the scripted result. The delay is in the phases when `phases` is set.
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
        if self.phases {
            in_phases(&context, wait)
                .await
                .unwrap_or(Err(TestError("no session")))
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

impl CallHandler for MockHandler {
    async fn call<C>(
        &self,
        context: C,
        _record: ConsumerRecord<Value>,
        _: DemandType,
    ) -> Result<(), TestError>
    where
        C: EventContext<Payload = Value>,
    {
        self.run(context).await
    }

    async fn end<C>(
        &self,
        context: C,
        _run: &RunRecords<Value>,
        _ran: usize,
        _first: (),
    ) -> Result<(), TestError>
    where
        C: EventContext<Payload = Value>,
    {
        self.run(context).await
    }

    fn discard<C>(&self, _context: C) -> impl Future<Output = Option<CallDiscarded>> + Send
    where
        C: EventContext<Payload = Value>,
    {
        ready(None)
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
    let session = context.state(Registered::new(LifecycleAccess))?;
    let gate = session.attempt_view().run_view();
    let ids = RunIds::for_test();
    gate.open_run(&ids);
    let call = TimeoutHandler {
        handler: MockHandler::with_delay(spent),
        timeout,
    };
    call.call(
        context.clone(),
        ConsumerRecord::Message(create_test_message()?),
        DemandType::Normal,
    )
    .await?;

    gate.extend_run(&ids, spent);
    let handler = MockHandler::with_delay(timeout * 100);
    let end = TimeoutHandler {
        handler: handler.clone(),
        timeout,
    };
    let start = Instant::now();
    let result = end.end(context, &run_records(2).await?, 1, ()).await;

    assert!(result.is_err(), "the end ended in {result:?}");
    assert!(handler.observed_cancellation());
    assert_eq!(start.elapsed(), timeout.saturating_sub(spent * 2));
    Ok(())
}

/// The timeout cancels a handler that uses the whole task budget in each
/// poll.
#[tokio::test(start_paused = true)]
async fn timeout_cancels_a_handler_that_uses_the_whole_budget() -> color_eyre::Result<()> {
    let timeout = Duration::from_millis(10);
    let context = MockEventContext::<Value>::new();
    let operation =
        async { Ok::<_, TestError>(spin(timeout * 2, || context.should_cancel()).await) };
    let cancelled = run_with_timeout(timeout, context.clone(), operation, "message").await?;
    ensure!(cancelled, "the handler never saw the cancel");
    Ok(())
}

/// The timeout cancels a handler only when it overruns the timeout, and the
/// handler still returns its own result. The cancel is a handler timeout,
/// with a warning, only while the handler call runs. When the phases of the
/// attempt started, it only marks their deadline. A phase start of an
/// earlier attempt never counts. A timeout past the range of the clock never
/// cancels.
///
/// The handler runs once, the event ends when the handler or the cancel ends
/// it, and the cancel flag is clear afterwards. A delay is even and a timeout
/// is odd, so no case ties.
#[test]
fn prop_timeout_cancels_only_an_overrun() {
    fn property(
        delay: Option<u8>,
        timeout: Option<u8>,
        failing: bool,
        // The attempt gate: whether the delay runs in the phases, and whether
        // an earlier attempt ran its phases before a reset.
        (phases, stale): (bool, bool),
        timer: bool,
    ) -> color_eyre::Result<()> {
        let delay = delay.map(|ms| Duration::from_millis(2 * u64::from(ms)));
        let timeout = timeout.map_or(Duration::MAX, |ms| {
            Duration::from_millis(2 * u64::from(ms) + 1)
        });
        let handler = MockHandler {
            delay,
            phases,
            result: if failing {
                Err(TestError("handler failed"))
            } else {
                Ok(())
            },
            ..MockHandler::success()
        };
        let subject = TimeoutHandler {
            handler: handler.clone(),
            timeout,
        };
        let (events, _captured) = capture_events(Level::WARN);
        // The subject shares the attempt gate of `earlier`, an earlier attempt
        // of its session, which ran its phases before the reset.
        let earlier = MockEventContext::<Value>::new();
        let session = earlier.state(Registered::new(LifecycleAccess))?;
        let (result, elapsed, context) = paused(async {
            let session = if stale {
                in_phases(&earlier, ready(())).await?;
                ensure!(
                    phase_start(&earlier).is_some(),
                    "the earlier attempt left no phase start on the gate"
                );
                session.next_attempt().await
            } else {
                session
            };
            let context = MockEventContext::new().with_session(session);
            let start = Instant::now();
            let result = if timer {
                let trigger = create_test_trigger();
                subject
                    .on_timer(context.clone(), trigger, DemandType::Normal)
                    .await
            } else {
                let message = create_test_message()?;
                subject
                    .on_message(context.clone(), message, DemandType::Normal)
                    .await
            };
            Ok((result.map_err(|error| error.0), start.elapsed(), context))
        })?;

        let overrun = delay.is_some_and(|delay| delay > timeout);
        let expected = if overrun {
            (Err("cancelled"), timeout)
        } else {
            let result = handler.result.clone().map_err(|error| error.0);
            (result, delay.unwrap_or_default())
        };
        ensure!(
            (result, elapsed) == expected,
            "the handler ended in {result:?} after {elapsed:?}, expected {expected:?}"
        );
        ensure!(handler.observed_cancellation() == overrun);
        ensure!(handler.call_count() == 1);
        ensure!(!context.should_cancel(), "the cancel flag stayed set");
        let warned = events.count("The handler ran longer than PROSODY_TIMEOUT");
        ensure!(
            warned == usize::from(overrun && !phases),
            "the timeout warned {warned} times"
        );
        Ok(())
    }
    QuickCheck::new().quickcheck(
        property as fn(Option<u8>, Option<u8>, bool, (bool, bool), bool) -> color_eyre::Result<()>,
    );
}
