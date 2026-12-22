//! Regression tests for the completion of a deferred timer.

use super::faults::dispatch_faulted;
use super::types::{
    ApplicationTimerEvent, ApplicationTimerOutcome, DeferredTimerEvent, DeferredTimerOutcome,
    TimerTraceEvent,
};
use super::*;
use crate::batch::AttemptError::Handler as Failed;
use crate::consumer::middleware::LeafHandler;
use crate::consumer::middleware::defer::error::DeferError;
use crate::consumer::middleware::tests::test_support::faults::{FaultKind, TimerOp, verify_passes};
use crate::consumer::middleware::tests::test_support::{MockEventContext, recording_session};
use crate::consumer::{DemandType, Keyed};
use crate::state::{EventRef, StateKey, TimerEventRef, registry::CollectionDefRegistry};
use quickcheck_macros::quickcheck;
use uuid::Uuid;

/// A retry fails to arm the next wake. Redelivery must keep the replacement.
///
/// A terminal or permanent error aborts the first pass, which leaves the head
/// in place, and the redelivery commits. A transient error reaches another
/// attempt inside the same dispatch, so one pass commits. With no retry layer,
/// a transient error reaches settle, which abandons the fire too.
#[test]
fn timer_write_failure_keeps_the_queue_covered() -> color_eyre::Result<()> {
    TEST_RUNTIME.block_on(async {
        for (kind, retried, expected_passes) in [
            (FaultKind::Terminal, true, 2),
            (FaultKind::Permanent, true, 2),
            (FaultKind::Transient, true, 1),
            (FaultKind::Transient, false, 2),
        ] {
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
            let fire = TimerTraceEvent::DeferredTimer(DeferredTimerEvent {
                key_idx: 0,
                expected_time: first,
                outcome: DeferredTimerOutcome::Success,
            });
            let fault = Some(Fault::Timer(TimerOp::ClearAndSchedule, kind));
            let passes = if retried {
                harness.execute_faulted(&fire, fault).await?
            } else {
                dispatch_faulted(&harness, &harness.handler, &fire, fault).await?
            };

            verify_passes(&passes)?;
            assert_eq!(passes.len(), expected_passes, "{passes:?}");
            assert_eq!(passes[0].consumed, Some(kind), "{passes:?}");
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
                    .map(|(trigger, _)| trigger.time),
                Some(first)
            );
            assert_eq!(harness.store.is_deferred(context.key()).await?, Some(0));
        }
        Ok(())
    })
}

#[quickcheck]
fn retry_keeps_its_replacement(
    count: u32,
    others: Vec<u32>,
    permanent: bool,
    commit: bool,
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
        harness.inner_handler.schedules = expected.clone();
        harness.inner_handler.commit = commit;

        let retry = TestHarness::create_deferred_timer_trigger(context.key(), 2000);
        if permanent {
            harness.inner_handler.set_outcome(HandlerOutcome::Permanent);
            if !commit {
                expected.clear();
            }
        }
        let key = StateKey::new(Uuid::nil(), retry.key.clone());
        let event = TimerEventRef::new(retry.timer_type, retry.time, retry.tag);
        let registry = CollectionDefRegistry::default();
        let (session, ..) = recording_session(registry, key, EventRef::Timer(event));
        let live = MockEventContext::new().with_session(session);
        let leaf = LeafHandler::new(harness.inner_handler);
        let base = harness.handler;
        let handler = defer_handler(leaf, harness.store.clone(), base.topic, base.partition)?;
        let result = handler
            .on_timer(live.clone(), retry, DemandType::Normal)
            .await;
        if permanent {
            assert!(matches!(
                result,
                Err(DeferError::Handler(Failed(OutcomeError::Permanent)))
            ));
        } else {
            result?;
        }
        assert_eq!(harness.store.deferred_times(context.key()).await?, expected);
        let wakes = live.durable_scheduled(TimerType::DeferredTimer);
        let count = harness.store.is_deferred(context.key()).await?;
        assert_eq!(count, (!expected.is_empty()).then_some(0));
        assert_eq!(wakes.is_empty(), expected.is_empty());
        Ok(())
    })
}
