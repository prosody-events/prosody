//! Regression tests for the completion of a deferred timer.

use super::faults::Fault;
use super::types::{
    ApplicationTimerEvent, ApplicationTimerOutcome, DeferredTimerEvent, DeferredTimerOutcome,
    TimerTraceEvent,
};
use super::{HandlerOutcome, OutcomeError, TEST_RUNTIME, TestHarness};
use crate::consumer::middleware::FallibleHandler;
use crate::consumer::middleware::defer::error::DeferError;
use crate::consumer::middleware::defer::timer::store::TimerDeferStore;
use crate::consumer::middleware::tests::test_support::faults::{FaultKind, TimerOp};
use crate::consumer::{DemandType, Keyed};
use crate::timers::TimerChange;
use crate::timers::datetime::CompactDateTime;
use quickcheck_macros::quickcheck;

/// A key holds two queued timers. The retry timer fires, the handler
/// succeeds, and the timer write for the next entry fails.
///
/// A terminal error aborts the first pass, which leaves the head in place,
/// and the redelivery commits. A transient error reaches another attempt
/// inside the same dispatch, so one pass commits.
#[test]
fn timer_write_failure_keeps_the_queue_covered() -> color_eyre::Result<()> {
    TEST_RUNTIME.block_on(async {
        for (kind, expected_passes) in [(FaultKind::Terminal, 2), (FaultKind::Transient, 1)] {
            let harness = TestHarness::for_keys(1)?;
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

/// Completion keeps every schedule from the retry, including its own time.
#[quickcheck]
fn retry_keeps_its_replacement(
    count: u32,
    others: Vec<u32>,
    permanent: bool,
) -> color_eyre::Result<()> {
    TEST_RUNTIME.block_on(async {
        let mut harness = TestHarness::new()?;
        let context = &harness.contexts[0];
        let first = TestHarness::create_trigger(context.key(), 1000);
        harness.store.defer_first_timer(&first).await?;
        harness.store.set_retry_count(context.key(), count).await?;

        let mut expected: Vec<_> = others.into_iter().map(CompactDateTime::from).collect();
        expected.push(first.time);
        expected.sort_unstable();
        expected.dedup();
        let mut change = TimerChange::default();
        for time in &expected {
            change.schedule(*time, opentelemetry::Context::new());
        }
        harness.handler.handler.change = Some(change.into());

        let retry = TestHarness::create_deferred_timer_trigger(context.key(), 2000);
        if permanent {
            harness.inner_handler.set_outcome(HandlerOutcome::Permanent);
        }
        let result = harness
            .handler
            .on_timer(context.clone(), retry, DemandType::Normal)
            .await;
        if permanent {
            assert!(matches!(
                result,
                Err(DeferError::Handler(OutcomeError::Permanent))
            ));
        } else {
            result?;
        }
        assert_eq!(harness.store.deferred_times(context.key()).await?, expected);
        assert_eq!(harness.store.is_deferred(context.key()).await?, Some(0));
        assert_eq!(context.active_deferred_timers().len(), 1);
        Ok(())
    })
}
