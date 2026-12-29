//! Regression tests for the completion of a deferred timer.

use super::types::{
    ApplicationTimerEvent, ApplicationTimerOutcome, DeferredTimerEvent, DeferredTimerOutcome,
    TimerTraceEvent,
};
use super::*;
use crate::consumer::Keyed;
use crate::consumer::middleware::tests::test_support::faults::{FaultKind, TimerOp};

/// A retry fails to arm the next retry timer. The handler schedules its own
/// time again, so that timer goes to the timer store. The queue keeps its
/// second entry, with a retry timer.
///
/// A terminal error aborts the first pass, which leaves the head in place,
/// and the redelivery commits. A transient error reaches another attempt
/// inside the same dispatch, so one pass commits.
#[test]
fn timer_write_failure_keeps_the_queue_covered() -> color_eyre::Result<()> {
    TEST_RUNTIME.block_on(async {
        for (kind, expected_passes) in [(FaultKind::Terminal, 2), (FaultKind::Transient, 1)] {
            let mut harness = TestHarness::for_keys(1)?;
            let first = CompactDateTime::from(1000_u32);
            let second = CompactDateTime::from(2000_u32);
            harness
                .execute_faulted(
                    &TimerTraceEvent::ApplicationTimer(ApplicationTimerEvent {
                        key_idx: 0,
                        time: first,
                        outcome: ApplicationTimerOutcome::Transient { defer: true },
                    }),
                    None,
                )
                .await?;
            harness
                .execute_faulted(
                    &TimerTraceEvent::ApplicationTimer(ApplicationTimerEvent {
                        key_idx: 0,
                        time: second,
                        outcome: ApplicationTimerOutcome::Queued,
                    }),
                    None,
                )
                .await?;

            harness.handler.handler.schedules.push(first);
            let passes = harness
                .execute_faulted(
                    &TimerTraceEvent::DeferredTimer(DeferredTimerEvent {
                        key_idx: 0,
                        expected_time: first,
                        outcome: DeferredTimerOutcome::Success,
                    }),
                    Some(Fault::Timer(TimerOp::ClearAndSchedule, kind)),
                )
                .await?;

            assert_eq!(passes.len(), expected_passes, "{passes:?}");
            assert_eq!(passes[0].consumed, Some(kind), "{passes:?}");
            assert!(passes[expected_passes - 1].committed, "{passes:?}");
            if kind == FaultKind::Terminal {
                assert_eq!(
                    passes[0].head,
                    Some(i64::from(i32::from(first))),
                    "{passes:?}"
                );
            }

            let context = &harness.contexts[0];
            assert_ne!(context.active_deferred_timers(), []);
            assert_eq!(context.active_application_timers(), [first]);
            assert_eq!(
                harness
                    .store
                    .get_next_deferred_timer(context.key())
                    .await?
                    .map(|(trigger, _)| trigger.time),
                Some(second)
            );
            assert_eq!(harness.store.is_deferred(context.key()).await?, Some(0));
        }
        Ok(())
    })
}
