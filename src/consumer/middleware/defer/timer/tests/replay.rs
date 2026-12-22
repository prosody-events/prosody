//! A timer lookup or write fails during a retry.

use super::faults::Fault;
use super::types::{
    ApplicationTimerEvent, ApplicationTimerOutcome, DeferredTimerEvent, DeferredTimerOutcome,
    TimerTraceEvent,
};
use super::{TEST_RUNTIME, TestHarness};
use crate::consumer::Keyed;
use crate::consumer::middleware::defer::timer::store::TimerDeferStore;
use crate::consumer::middleware::tests::test_support::faults::{FaultKind, TimerOp};
use crate::timers::datetime::CompactDateTime;

/// A key holds two queued timers. The retry timer fires, the handler
/// needs a timer lookup and a write for the next entry.
///
/// A terminal error aborts the first pass, which leaves the head in place,
/// and the redelivery commits. A transient error reaches another attempt
/// inside the same dispatch, so one pass commits.
#[test]
fn timer_write_failure_keeps_the_queue_covered() -> color_eyre::Result<()> {
    TEST_RUNTIME.block_on(async {
        for (operation, kind, expected_passes) in [
            (TimerOp::ClearAndSchedule, FaultKind::Terminal, 2),
            (TimerOp::ClearAndSchedule, FaultKind::Transient, 1),
            (TimerOp::Scheduled, FaultKind::Permanent, 2),
        ] {
            let harness = TestHarness::for_keys(1)?;
            let first = CompactDateTime::from(1000_u32);
            let second = CompactDateTime::from(2000_u32);
            harness
                .execute_faulted(
                    &TimerTraceEvent::ApplicationTimer(ApplicationTimerEvent {
                        key_idx: 0,
                        time: first,
                        tag: 0,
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
                        tag: 1,
                        outcome: ApplicationTimerOutcome::Queued,
                    }),
                    None,
                )
                .await?;

            let passes = harness
                .execute_faulted(
                    &TimerTraceEvent::DeferredTimer(DeferredTimerEvent {
                        key_idx: 0,
                        expected_time: first,
                        tag: 0,
                        outcome: DeferredTimerOutcome::Success,
                    }),
                    Some(Fault::Timer(operation, kind)),
                )
                .await?;

            assert_eq!(passes.len(), expected_passes, "{passes:?}");
            let expected = if expected_passes == 2 {
                FaultKind::Terminal
            } else {
                kind
            };
            assert_eq!(passes[0].consumed, Some(expected), "{passes:?}");
            assert!(passes[expected_passes - 1].committed, "{passes:?}");
            if expected_passes == 2 {
                assert_eq!(
                    passes[0].head,
                    Some(i64::from(i32::from(first))),
                    "{passes:?}"
                );
            }

            let context = &harness.contexts[0];
            assert_ne!(context.active_deferred_timers(), []);
            assert_eq!(
                harness
                    .store
                    .get_next_deferred_timer(context.key())
                    .await?
                    .map(|row| row.trigger.time),
                Some(second)
            );
            assert_eq!(harness.store.is_deferred(context.key()).await?, Some(0));
        }
        Ok(())
    })
}
