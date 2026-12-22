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

        for event in trace.events {
            check_event(&harness, &mut model, &event).await?;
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
            application(
                time,
                0_i32,
                ApplicationTimerOutcome::Transient { defer: true },
            ),
            application(time, 1_i32, ApplicationTimerOutcome::Queued),
            TimerTraceEvent::DeferredTimer(DeferredTimerEvent {
                key_idx: 0,
                expected_time: time,
                outcome: DeferredTimerOutcome::Success,
            }),
        ] {
            check_event(&harness, &mut model, &event).await?;
        }
        harness.decider.set_next(false);
        for (time, tag, outcome) in [
            (5631_u32, 3_i32, HandlerOutcome::Permanent),
            (10183_u32, 4_i32, HandlerOutcome::Transient),
        ] {
            harness.inner_handler.set_outcome(outcome);
            let event = application(
                CompactDateTime::from(time),
                tag,
                ApplicationTimerOutcome::Queued,
            );
            check_event(&harness, &mut model, &event).await?;
        }
        Ok(())
    })
}
