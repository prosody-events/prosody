use super::*;
use crate::consumer::event_context::EventContext;
use crate::consumer::message::ConsumerMessage;
use crate::consumer::middleware::run::{Ran, RunEnd, RunHandler, RunIds, RunMessages};
use crate::consumer::middleware::tests::test_support::{
    MockEventContext, RecordingTimer, ScriptedHandler, ScriptedHook, TestError,
    create_test_message, create_test_trigger,
};
use crate::consumer::partition::ShutdownPhase;
use crate::error::ErrorCategory;
use crate::state::marker::RunList;
use crate::test_util::{CapturedEvents, capture_events};
use crate::timers::TimerType;
use crate::timers::datetime::CompactDateTime;
use color_eyre::eyre::{Result, bail};
use quickcheck::{QuickCheck, TestResult};
use std::future::ready;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;
use tokio::runtime::Builder;
use tokio::sync::watch;
use tokio::time::{sleep as tokio_sleep, timeout};
use tracing::{Level, Span};
use uuid::Uuid;

use dispatch_signals::create_offset_tracker;

fn create_retry_handler<T>(handler: T, max_retries: u32) -> RetryHandler<T> {
    RetryHandler {
        base_delay_millis: 1, // Very short for tests
        max_delay_millis: 10,
        max_retries,
        topic: "test-topic".into(),
        partition: 0,
        aborts: Arc::default(),
        handler,
    }
}

// On each attempt, `RetryHandler::run` retries, stops with an error, or stops
// with success. `expected_outcome` predicts the call count, final result,
// and demand for each attempt, including the retry ordinal.
// `transient_error_fails_after_max_retries` remains the literal anchor.

#[test]
fn prop_retry_classification_arithmetic() {
    /// Predicts `(call_count, is_err, demand_types)` for a scripted
    /// `failures` sequence and `max_retries`, mirroring `RetryHandler::run`'s
    /// per-attempt classification exactly.
    fn expected_outcome(
        failures: &[ErrorCategory],
        max_retries: u32,
        demand: DemandType,
    ) -> (usize, bool, Vec<DemandType>) {
        let mut demand_types = vec![demand];
        let mut attempt: u32 = 0;
        loop {
            attempt += 1;
            let Some(&category) = failures.get((attempt - 1) as usize) else {
                return (attempt as usize, false, demand_types);
            };
            match category {
                ErrorCategory::Transient if attempt <= max_retries => {}
                _ => return (attempt as usize, true, demand_types),
            }
            demand_types.push(DemandType::Failure {
                retry: demand.retry().saturating_add(attempt),
            });
        }
    }

    fn property(raw_failures: Vec<u8>, max_retries_raw: u8, demand: DemandType) -> TestResult {
        // Bound both axes so each iteration's paused-clock retry loop stays
        // fast while still crossing the zero/non-zero and
        // exhausted/not-exhausted boundaries.
        let failures: Vec<ErrorCategory> = raw_failures
            .into_iter()
            .take(6)
            .map(|b| match b % 3 {
                0 => ErrorCategory::Transient,
                1 => ErrorCategory::Permanent,
                _ => ErrorCategory::Terminal,
            })
            .collect();
        let max_retries = u32::from(max_retries_raw % 4);
        let (expected_calls, expected_err, expected_demand_types) =
            expected_outcome(&failures, max_retries, demand);

        let runtime = Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build();
        let Ok(runtime) = runtime else {
            return TestResult::error("failed to build paused runtime");
        };
        runtime.block_on(async move {
            let handler = ScriptedHandler::failing_then_success(failures);
            let retry_handler = create_retry_handler(handler.clone(), max_retries);
            let context = MockEventContext::new();
            let message = match create_test_message() {
                Ok(message) => message,
                Err(error) => return TestResult::error(format!("create_test_message: {error}")),
            };

            let result =
                FallibleHandler::on_message(&retry_handler, context, message, demand).await;

            if result.is_err() != expected_err {
                return TestResult::error(format!(
                    "result.is_err()={} expected={expected_err}",
                    result.is_err(),
                ));
            }
            if handler.call_count() != expected_calls {
                return TestResult::error(format!(
                    "call_count={} expected={expected_calls}",
                    handler.call_count(),
                ));
            }
            let demand_types = handler.recorded_demand_types();
            if demand_types != expected_demand_types {
                return TestResult::error(format!(
                    "demand_types={demand_types:?} expected={expected_demand_types:?}",
                ));
            }
            TestResult::passed()
        })
    }

    QuickCheck::new().quickcheck(property as fn(Vec<u8>, u8, DemandType) -> TestResult);
}

/// Named anchor: pins the exact "1 + `max_retries`" call count as a literal,
/// independent of `prop_retry_classification_arithmetic`'s model.
#[tokio::test]
async fn transient_error_fails_after_max_retries() -> Result<()> {
    let handler = ScriptedHandler::always_failing(ErrorCategory::Transient);
    let retry_handler = create_retry_handler(handler.clone(), 3);
    let context = MockEventContext::new();
    let message = create_test_message()?;

    let result =
        FallibleHandler::on_message(&retry_handler, context, message, DemandType::Normal).await;

    assert!(result.is_err(), "Should fail after max retries");
    // First attempt + 3 retries = 4 total calls
    assert_eq!(
        handler.call_count(),
        4,
        "Should attempt 1 + max_retries times"
    );
    Ok(())
}

// === Shutdown Tests ===

#[tokio::test]
async fn shutdown_during_retry_sleep_returns_error() -> Result<()> {
    let handler = ScriptedHandler::always_failing(ErrorCategory::Transient);
    // Use longer delays to give time for shutdown signal
    let retry_handler = RetryHandler {
        base_delay_millis: 1000, // 1 second base delay
        max_delay_millis: 10000,
        ..create_retry_handler(handler.clone(), 10)
    };
    let context = MockEventContext::new();
    let message = create_test_message()?;

    // Spawn the retry operation
    let ctx = context.clone();
    let handle = tokio::spawn(async move {
        FallibleHandler::on_message(&retry_handler, ctx, message, DemandType::Normal).await
    });

    // Wait a bit for the first failure and retry sleep to start
    tokio_sleep(Duration::from_millis(50)).await;

    // Signal shutdown
    context.request_shutdown();

    // Should complete quickly due to shutdown; the deadline is a hang-guard,
    // not the assertion.
    let Ok(join_result) = timeout(Duration::from_millis(500), handle).await else {
        bail!("retry loop did not observe the shutdown signal within 500ms");
    };
    let result = join_result?;

    assert!(result.is_err(), "Should return error on shutdown");
    Ok(())
}

// === Terminal Abort Alerts ===

const TERMINAL_ABORT: &str = "A retry cannot fix this error, so Prosody commits no later offsets";
const INNER_RETURN: &str = "returns the error to the outer middleware";

/// Runs two messages that fail `Terminal` through `retry_handler` and returns
/// the events at `level` or more severe.
async fn terminal_abort_events<H>(
    retry_handler: &H,
    shutdown: bool,
    level: Level,
) -> Result<CapturedEvents>
where
    H: EventHandler<Payload = serde_json::Value>,
{
    let (events, _guard) = capture_events(level);
    let tracker = create_offset_tracker();
    for offset in 0..2 {
        let context = MockEventContext::new();
        if shutdown {
            context.request_shutdown();
        }
        let uncommitted_offset = tracker.take(offset).await?;
        let message = create_test_message()?.into_uncommitted(uncommitted_offset);
        EventHandler::on_message(retry_handler, context, message, DemandType::Normal).await;
    }
    assert_eq!(tracker.shutdown().await, None, "offsets should be aborted");
    Ok(events)
}

/// A `Terminal` abort outside shutdown holds the partition, so the partition's
/// first abort alerts and a later abort logs at warn. A timer abort does not
/// hold the partition, so it does not use up that alert. An inner layer leaves
/// the outcome to the outer layer, so it logs below warn. A shutdown abort is
/// expected and does not log.
#[tokio::test]
async fn terminal_abort_alerts_once_per_partition() -> Result<()> {
    let handler = ScriptedHandler::always_failing(ErrorCategory::Terminal);
    for (level, aborts) in [(Level::ERROR, 1), (Level::WARN, 2)] {
        let outer = create_retry_handler(handler.clone(), 10);
        let (timer, ..) = RecordingTimer::new(create_test_trigger());
        EventHandler::on_timer(&outer, MockEventContext::new(), timer, DemandType::Normal).await;
        let events = terminal_abort_events(&outer, false, level).await?;
        assert_eq!(events.count(TERMINAL_ABORT), aborts, "{level}");

        let nested = create_retry_handler(create_retry_handler(handler.clone(), 10), 10);
        let events = terminal_abort_events(&nested, false, level).await?;
        assert_eq!(events.count(TERMINAL_ABORT), aborts, "{level}");
        assert_eq!(events.count(INNER_RETURN), 0, "{level}");

        let shutdown = create_retry_handler(handler.clone(), 10);
        let events = terminal_abort_events(&shutdown, true, level).await?;
        assert_eq!(events.count(TERMINAL_ABORT), 0, "{level}");
    }
    assert_eq!(handler.call_count(), 14);
    Ok(())
}

/// Every run of the scripted handler fails its first call `Terminal`, so the
/// run ends abandoned.
impl RunHandler for ScriptedHandler {
    fn on_run<C>(
        &self,
        _context: C,
        _run: &RunMessages<serde_json::Value>,
    ) -> impl Future<Output = Ran<(), TestError>> + Send
    where
        C: EventContext<Payload = serde_json::Value>,
    {
        ready(Ran {
            calls: vec![Err(TestError(ErrorCategory::Terminal))],
            end: RunEnd::Abandoned,
        })
    }
}

/// A run that a `Terminal` call abandons alerts as a message abort does. The
/// partition's first abandon alerts, and a later abandon logs at warn. A
/// shutdown abandon does not log.
#[tokio::test]
async fn abandoned_run_alerts_once_per_partition() -> Result<()> {
    let message = create_test_message()?;
    let (_phase, shutdown) = watch::channel(ShutdownPhase::default());
    let ids = RunIds::new(Uuid::nil(), RunList::default());
    let run = RunMessages::new(message.key().clone(), vec![message], ids, shutdown);
    for (level, aborts) in [(Level::ERROR, 1), (Level::WARN, 2)] {
        for shutdown in [false, true] {
            let retry = create_retry_handler(ScriptedHandler::success(), 10);
            let (events, _guard) = capture_events(level);
            for _ in 0..2_u8 {
                let context = MockEventContext::new();
                if shutdown {
                    context.request_shutdown();
                }
                let ran = retry.on_run(context, &run).await;
                assert_eq!(ran.end, RunEnd::Abandoned);
            }
            let expected = if shutdown { 0 } else { aborts };
            assert_eq!(
                events.count(TERMINAL_ABORT),
                expected,
                "{level}, shutdown {shutdown}"
            );
        }
    }
    Ok(())
}

// === Timer Path Smoke ===
//
// The timer path shares `RetryHandler::run` verbatim with the message path
// (`on_timer` differs only in what it invokes); the classification
// arithmetic is proved once above. This smoke just confirms the timer
// dispatch wires into that shared loop at all.

#[tokio::test]
async fn timer_transient_error_retries_then_succeeds() {
    let handler = ScriptedHandler::failing_then_success(vec![ErrorCategory::Transient]);
    let retry_handler = create_retry_handler(handler.clone(), 3);
    let context = MockEventContext::new();
    let trigger = create_test_trigger();

    let result =
        FallibleHandler::on_timer(&retry_handler, context, trigger, DemandType::Normal).await;

    assert!(result.is_ok());
    assert_eq!(handler.call_count(), 2);
}

// === Backoff Calculation Tests ===

#[test]
fn sleep_time_has_exponential_growth_with_jitter() {
    let handler = ScriptedHandler::success();
    let retry_handler = RetryHandler {
        base_delay_millis: 100,
        max_delay_millis: 10000,
        ..create_retry_handler(handler, 10)
    };

    // Collect multiple samples to verify jitter randomness
    let mut samples_attempt_1: Vec<u64> = Vec::new();
    let mut samples_attempt_3: Vec<u64> = Vec::new();

    for _ in 0_u32..100_u32 {
        samples_attempt_1.push(retry_handler.sleep_time(1).as_millis() as u64);
        samples_attempt_3.push(retry_handler.sleep_time(3).as_millis() as u64);
    }

    // Attempt 1: exp_backoff = 2^1 * 100 = 200ms, jitter in [0, 200)
    let max_attempt_1 = samples_attempt_1.iter().max().copied().unwrap_or(u64::MAX);
    assert!(max_attempt_1 < 200, "Attempt 1 jitter should be < 200ms");

    // Attempt 3: exp_backoff = 2^3 * 100 = 800ms, jitter in [0, 800)
    let max_attempt_3 = samples_attempt_3.iter().max().copied().unwrap_or(u64::MAX);
    assert!(max_attempt_3 < 800, "Attempt 3 jitter should be < 800ms");

    // Verify there's some variation (jitter is working)
    let min_attempt_3 = samples_attempt_3.iter().min().copied().unwrap_or(u64::MAX);
    assert!(
        max_attempt_3 > min_attempt_3 + 50,
        "Jitter should introduce variation"
    );
}

#[test]
fn sleep_time_survives_zero_backoff() {
    // A sub-millisecond base delay truncates exp_backoff to 0; the jitter
    // bound must clamp instead of panicking on an empty range.
    let retry_handler = RetryHandler {
        base_delay_millis: 0,
        max_delay_millis: 0,
        ..create_retry_handler(ScriptedHandler::success(), 10)
    };

    assert_eq!(retry_handler.sleep_time(1), Duration::ZERO);
}

#[test]
fn sleep_time_capped_at_max_delay() {
    let handler = ScriptedHandler::success();
    let retry_handler = RetryHandler {
        base_delay_millis: 100,
        max_delay_millis: 500,
        ..create_retry_handler(handler, 10)
    };

    // Attempt 10: exp_backoff = 2^10 * 100 = 102400ms, but capped at 500ms
    // Jitter should be in [0, 500)
    for _ in 0_u32..100_u32 {
        let sleep = retry_handler.sleep_time(10).as_millis() as u64;
        assert!(sleep < 500, "Sleep time should be capped at max_delay");
    }
}

mod attempt_boundary;
mod dispatch_signals;
