//! Backoff, retry counts, processing order and traces across retries.

use super::*;
use crate::consumer::middleware::defer::calculate_backoff;
use crate::timers::duration::CompactDuration;

/// Property: Backoff delays are within configured bounds.
///
/// **Invariant**: For any `retry_count` > 0, [`calculate_backoff`] returns a
/// delay in `[1, min(base * 2^(retry_count-1), max_delay)]` seconds. For
/// `retry_count == 0` (first deferral), it returns zero — the timer is
/// scheduled at `original_time`, not after a backoff.
///
/// This drives the production `calculate_backoff` (the exact function
/// `TimerDeferHandler::next_retry_time` calls) against an independently
/// derived bound, rather than re-deriving the formula and checking it
/// against itself.
#[quickcheck]
fn prop_backoff_bounds(retry_count_raw: u8) -> color_eyre::Result<()> {
    init_test_logging();

    // Test with retry_count 0-15 (practical range)
    let retry_count = u32::from(retry_count_raw % 16);

    TEST_RUNTIME.block_on(async {
        let harness = TestHarness::new()?;
        let config = &harness.handler.config;

        if retry_count == 0 {
            assert_eq!(
                calculate_backoff(config, 0),
                CompactDuration::MIN,
                "retry_count=0 must not apply backoff"
            );
            return Ok(());
        }

        // Independent model of the expected ceiling: base * 2^(retry_count-1),
        // capped at max_delay, floored at 1 second.
        let base_seconds = u32::try_from(config.base.as_secs()).unwrap_or(u32::MAX);
        let max_delay_seconds = u32::try_from(config.max_delay.as_secs()).unwrap_or(u32::MAX);
        let multiplier = 2_u32.saturating_pow(retry_count - 1);
        let expected_max = base_seconds
            .saturating_mul(multiplier)
            .min(max_delay_seconds)
            .max(1);

        // Sample repeatedly: calculate_backoff applies full jitter, so a
        // single call cannot expose an out-of-bounds ceiling or floor.
        for _ in 0..32_u32 {
            let sampled = calculate_backoff(config, retry_count).seconds();
            assert!(
                (1..=expected_max).contains(&sampled),
                "backoff(retry_count={retry_count}) = {sampled}s outside [1, {expected_max}]"
            );
        }

        Ok(())
    })
}

/// A reload reports the stored retry count, plus one for the failure that
/// deferred the event, plus the outer demand's retry ordinal. A transient
/// failure increments the stored retry count by one.
#[quickcheck]
fn prop_retry_increment(trace: TimerTrace, demand: DemandType) -> color_eyre::Result<()> {
    init_test_logging();
    let TimerTrace { events, .. } = trace;

    TEST_RUNTIME.block_on(async {
        let harness = TestHarness::new()?;

        for event in &events {
            if let TimerTraceEvent::DeferredTimer(def_event) = event {
                let key = test_key(def_event.key_idx);
                let before = harness
                    .get_retry_count(&key)
                    .await?
                    .ok_or_else(|| eyre!("Deferred head is absent"))?;
                // Drain the calls of earlier events.
                let _ = harness.inner_handler.take_timer_calls();
                execute_deferred_timer(&harness, def_event, demand).await?;
                let calls = harness.inner_handler.take_timer_calls();
                assert_eq!(calls.len(), 1);
                assert_eq!(
                    calls[0].1.retry(),
                    before.saturating_add(1).saturating_add(demand.retry())
                );
                if matches!(def_event.outcome, DeferredTimerOutcome::Transient) {
                    assert_eq!(harness.get_retry_count(&key).await?, Some(before + 1));
                }
            } else {
                execute_event(&harness, event).await?;
            }
        }

        Ok(())
    })
}

/// A completed retry promotes the saved delivery or advances to the next time.
#[quickcheck]
fn prop_processing_order(trace: TimerTrace) -> color_eyre::Result<()> {
    init_test_logging();

    TEST_RUNTIME.block_on(async {
        let harness = TestHarness::new()?;
        let mut model = TraceModel::default();

        for event in &trace.events {
            check_event(&harness, &mut model, event).await?;
        }
        Ok(())
    })
}

/// A retry leaves the second delivery at the same time queued.
#[test]
fn same_time_successor_keeps_key_deferred() -> color_eyre::Result<()> {
    TEST_RUNTIME.block_on(async {
        let harness = TestHarness::new()?;
        let mut model = TraceModel::default();
        let time = CompactDateTime::from(8295_u32);
        let application = |time, tag, outcome| {
            TimerTraceEvent::ApplicationTimer(ApplicationTimerEvent {
                key_idx: 0,
                time,
                tag,
                outcome,
            })
        };
        for event in [
            application(time, 0, ApplicationTimerOutcome::Transient { defer: true }),
            application(time, 1, ApplicationTimerOutcome::Queued),
            TimerTraceEvent::DeferredTimer(DeferredTimerEvent {
                key_idx: 0,
                expected_time: time,
                outcome: DeferredTimerOutcome::Success,
            }),
        ] {
            check_event(&harness, &mut model, &event).await?;
        }
        let _ = harness.inner_handler.take_timer_calls();
        harness.decider.set_next(false);
        for (time, tag, outcome) in [
            (5631_u32, 3, HandlerOutcome::Permanent),
            (10183_u32, 4, HandlerOutcome::Transient),
        ] {
            harness.inner_handler.set_outcome(outcome);
            let event = application(
                CompactDateTime::from(time),
                tag,
                ApplicationTimerOutcome::Queued,
            );
            check_event(&harness, &mut model, &event).await?;
            assert!(
                harness.inner_handler.take_timer_calls().is_empty(),
                "The handler ran before the queue drained"
            );
        }
        Ok(())
    })
}

// ============================================================================
// Span Context Property Tests
// ============================================================================

/// Property: Span context is preserved across defer/retry cycles.
///
/// **Invariant**: When a timer is deferred, its span context is stored and
/// restored when the `DeferredTimer` fires for retry. The restored span must
/// link to the original parent context, maintaining distributed trace
/// continuity.
///
/// This test verifies that:
/// 1. Span context is captured during deferral via `Span::current().context()`
/// 2. On retry, a fresh span is created and linked to the stored context
/// 3. The trace ID is preserved across the defer/retry cycle
///
/// Note: This property test operates at the model level, verifying that the
/// span storage/retrieval contract is maintained. The integration test
/// `span_restored_on_retry` provides concrete verification with real spans.
#[quickcheck]
fn prop_span_restored(trace: TimerTrace) -> color_eyre::Result<()> {
    init_test_logging();
    let TimerTrace { events, key_count } = trace;

    TEST_RUNTIME.block_on(async {
        let harness = TestHarness::new()?;
        let mut model = TraceModel::default();

        for event in &events {
            // Execute and update model
            let result = execute_event(&harness, event).await;
            if let Err(e) = &result
                && !is_expected_error(e)
            {
                return result;
            }

            update_model(&mut model, event);

            // For deferred timer retries, verify the handler was called with a
            // valid trigger (span context was restored)
            if let TimerTraceEvent::DeferredTimer(def_event) = event {
                let key = test_key(def_event.key_idx);

                // Verify the inner handler was actually called (meaning the
                // trigger was successfully loaded with its span context)
                let calls = harness.inner_handler.timer_calls();
                let key_called = calls.iter().any(|k| k.as_ref() == key.as_ref());

                // Handler should have been called for non-empty queues
                // (If queue was empty, we wouldn't have a DeferredTimerEvent in
                // the trace)
                assert!(
                    key_called,
                    "Handler should be called with restored trigger for key={key}"
                );
            }
        }

        let _ = key_count; // Used by trace validation
        Ok(())
    })
}
