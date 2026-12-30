//! A failure after a single retry must leave the next message covered.

use super::TEST_RUNTIME;
use super::faults::Fault;
use super::harness::TestHarness;
use super::store::StoreOp;
use super::types::{MessageEvent, MessageOutcome, TimerEvent, TimerOutcome, TraceEvent};
use crate::consumer::middleware::defer::message::store::MessageDeferStore;
use crate::consumer::middleware::tests::test_support::faults::{FaultKind, TimerOp};
use crate::timers::duration::CompactDuration;

/// A failed replacement leaves the head in place until retry. A rejected
/// count reset follows removal, so redelivery must not consume the next entry.
#[test]
fn timer_write_failure_keeps_the_queue_covered() -> color_eyre::Result<()> {
    TEST_RUNTIME.block_on(async {
        for kind in [
            FaultKind::Terminal,
            FaultKind::Transient,
            FaultKind::Permanent,
        ] {
            let harness = TestHarness::new(1)?;
            let defer = MessageOutcome::Transient {
                defer: true,
                max_backoff: CompactDuration::MIN,
            };
            for (offset, outcome) in [(1, defer), (2, MessageOutcome::Queued)] {
                let event = TraceEvent::Message(MessageEvent {
                    key_idx: 0,
                    offset,
                    outcome,
                });
                harness.execute_faulted(&event, None).await?;
            }
            let (outcome, fault) = match kind {
                FaultKind::Permanent => (
                    TimerOutcome::Permanent,
                    Fault::Store(StoreOp::IncrementRetryCount, kind),
                ),
                _ => (
                    TimerOutcome::Success,
                    Fault::Timer(TimerOp::ClearAndSchedule, kind),
                ),
            };
            let event = TraceEvent::Timer(TimerEvent {
                key_idx: 0,
                offset: 1,
                outcome,
            });
            let passes = harness.execute_faulted(&event, Some(fault)).await?;
            let expected_passes = if kind == FaultKind::Terminal { 2 } else { 1 };
            assert_eq!(passes.len(), expected_passes, "{passes:?}");
            assert_eq!(passes[0].consumed, Some(kind), "{passes:?}");
            assert!(passes[expected_passes - 1].committed, "{passes:?}");
            if kind == FaultKind::Terminal {
                assert_eq!(passes[0].head, Some(1), "{passes:?}");
            }

            let key = harness.key(0);
            assert!(harness.capture().has_active_timer(key));
            assert_eq!(
                harness
                    .store()
                    .get_next_deferred_message(key)
                    .await?
                    .map(|(offset, _)| offset),
                Some(2)
            );
            assert_eq!(harness.store().is_deferred(key).await?, Some(0));
        }
        Ok(())
    })
}
