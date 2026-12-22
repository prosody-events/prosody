//! Replays layer faults with fixed traces: the retry timer write fails after
//! the handler succeeds, and a store step of a live message fails.

use super::TEST_RUNTIME;
use super::faults::{Fault, dispatch_faulted};
use super::harness::TestHarness;
use super::store::StoreOp;
use super::types::{MessageEvent, MessageOutcome, TimerEvent, TimerOutcome, TraceEvent};
use crate::consumer::middleware::defer::message::store::MessageDeferStore;
use crate::consumer::middleware::tests::test_support::faults::{FaultKind, TimerOp, verify_passes};
use crate::timers::duration::CompactDuration;

/// A key holds two queued messages. The retry timer fires, the handler
/// succeeds, and the timer write for the next message fails.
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
            let harness = TestHarness::new(1)?;
            harness
                .execute_faulted(
                    &TraceEvent::Message(MessageEvent {
                        key_idx: 0,
                        offset: 1,
                        outcome: MessageOutcome::Transient {
                            defer: true,
                            max_backoff: CompactDuration::MIN,
                        },
                    }),
                    None,
                )
                .await?;
            harness
                .execute_faulted(
                    &TraceEvent::Message(MessageEvent {
                        key_idx: 0,
                        offset: 2,
                        outcome: MessageOutcome::Queued,
                    }),
                    None,
                )
                .await?;

            let fire = TraceEvent::Timer(TimerEvent {
                key_idx: 0,
                offset: 1,
                outcome: TimerOutcome::Success,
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

/// A permanent failure of a store step of a live message commits the
/// message. Only a fire of the retry timer abandons on such a failure. The
/// faults hit the queue check, the first deferral, and an append.
#[test]
fn live_permanent_store_fault_commits_the_message() -> color_eyre::Result<()> {
    TEST_RUNTIME.block_on(async {
        let defers = MessageOutcome::Transient {
            defer: true,
            max_backoff: CompactDuration::MIN,
        };
        let cases = [
            (StoreOp::IsDeferred, None, MessageOutcome::Success),
            (StoreOp::DeferFirst, None, defers.clone()),
            (
                StoreOp::DeferAdditional,
                Some(defers),
                MessageOutcome::Queued,
            ),
        ];
        for (op, earlier, outcome) in cases {
            let harness = TestHarness::new(1)?;
            if let Some(outcome) = earlier {
                let event = MessageEvent {
                    key_idx: 0,
                    offset: 1,
                    outcome,
                };
                harness
                    .execute_faulted(&TraceEvent::Message(event), None)
                    .await?;
            }
            let event = MessageEvent {
                key_idx: 0,
                offset: 2,
                outcome,
            };
            let fault = Some(Fault::Store(op, FaultKind::Permanent));
            let passes = harness
                .execute_faulted(&TraceEvent::Message(event), fault)
                .await?;

            assert_eq!(passes.len(), 1, "{op:?}: {passes:?}");
            assert_eq!(passes[0].consumed, Some(FaultKind::Permanent), "{op:?}");
            assert!(passes[0].committed, "{op:?}: {passes:?}");
        }
        Ok(())
    })
}
