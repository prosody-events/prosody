//! Fault traces and source settlement records.

use super::TimerOperation;
use super::capture::KeyedMockContext;
use super::reload::dispatch;
use super::store::StoreOp;
use super::types::{ApplicationTimerOutcome, DeferredTimerOutcome, TimerTrace, TimerTraceEvent};
use super::{HandlerOutcome, OutcomeHandler, TestHarness};
use crate::Key;
use crate::consumer::EventHandler;
use crate::consumer::event_context::EventContext;
use crate::consumer::middleware::defer::timer::store::{Selected, TimerDeferStore};
pub use crate::consumer::middleware::tests::test_support::faults::Pass;
use crate::consumer::middleware::tests::test_support::faults::TimerError;
use crate::consumer::middleware::tests::test_support::faults::{Fault as StoreFault, FaultKind};
use crate::consumer::middleware::tests::test_support::faults::{retry, verify_passes};
use crate::consumer::middleware::tests::test_support::{MockEventContext, RecordingTimer, paused};
use crate::consumer::middleware::{Settlement, SettlementHandler};
use crate::consumer::{DemandType, Keyed};
use crate::error::ErrorCategory;
use crate::state::session::sealed::StateLifecycle;
use crate::timers::datetime::CompactDateTime;
use crate::timers::{TimerType, Trigger};
use color_eyre::eyre::WrapErr;
use color_eyre::eyre::{bail, ensure};
use quickcheck::{Arbitrary, Gen, TestResult};
use quickcheck_macros::quickcheck;
use std::future::{Ready, ready};
use std::slice;
use std::sync::atomic::Ordering;
use uuid::Uuid;

/// A fault over this twin's store operations.
pub type Fault = StoreFault<StoreOp>;

/// A base trace with one optional fault per event.
#[derive(Clone, Debug)]
pub struct FaultedTrace {
    pub trace: TimerTrace,
    pub faults: Vec<Option<Fault>>,
}

impl SettlementHandler for OutcomeHandler {
    fn settlement(_: Result<&Self::Output, &Self::Error>) -> Settlement {
        Settlement::Final
    }
}

impl Arbitrary for FaultedTrace {
    fn arbitrary(g: &mut Gen) -> Self {
        let trace = TimerTrace::arbitrary(g);
        let faults = trace
            .events
            .iter()
            .map(|_| (u8::arbitrary(g) % 4 == 0).then(|| Fault::arbitrary(g)))
            .collect();
        Self { trace, faults }
    }

    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        let faults = self.faults.clone();
        let prefixes = self.trace.shrink().map(move |trace| Self {
            faults: faults[..trace.events.len()].to_vec(),
            trace,
        });
        let value = self.clone();
        let removals = (0..self.faults.len()).filter_map(move |index| {
            value.faults[index]?;
            let mut shrunk = value.clone();
            shrunk.faults[index] = None;
            Some(shrunk)
        });
        Box::new(prefixes.chain(removals))
    }
}

/// Runs one timer event through the settlement boundary.
/// Redelivers an abandoned source once with the same trigger.
/// Returns no record when the key has no deferred timer.
pub(super) async fn execute_faulted(
    harness: &TestHarness,
    event: &TimerTraceEvent,
    fault: Option<Fault>,
) -> color_eyre::Result<Vec<Pass>> {
    let index = match event {
        TimerTraceEvent::ApplicationTimer(e) => e.key_idx,
        TimerTraceEvent::DeferredTimer(e) => e.key_idx,
    };
    let context = &harness.contexts[index];
    let phase = context.next_fault.phase().clone();
    phase.reassign();
    let handler = retry(harness.handler.clone())?;
    harness.failable_store.next_fault.set(None);
    context.next_fault.set(None);

    let (time, kind) = match event {
        TimerTraceEvent::ApplicationTimer(e) => (e.time, TimerType::Application),
        TimerTraceEvent::DeferredTimer(_) => {
            let Some(time) = context.active_deferred_timers().first().copied() else {
                return Ok(Vec::new());
            };
            (time, TimerType::DeferredTimer)
        }
    };
    if kind == TimerType::Application {
        context.active_timers.lock().push((time, kind));
    }
    let trigger = Trigger::for_testing(context.key().clone(), time, kind);
    match fault {
        Some(Fault::Store(op, kind)) => harness.failable_store.next_fault.set(Some((op, kind))),
        Some(Fault::Timer(op, kind)) => context.next_fault.set(Some((op, kind))),
        // The source already fired. The trace removes the timer outside the
        // handler.
        Some(Fault::LostTimer) => context
            .active_timers
            .lock()
            .retain(|(_, kind)| *kind != TimerType::DeferredTimer),
        Some(Fault::Revoke(calls)) => phase.arm(calls),
        None => {}
    }

    let mut passes = Vec::with_capacity(2);
    for _ in 0_u8..2 {
        phase.fire((kind == TimerType::DeferredTimer).then_some(time));
        let before = harness.store.get_next_deferred_timer(context.key()).await?;
        let outcome = match event {
            TimerTraceEvent::ApplicationTimer(e) => match e.outcome {
                ApplicationTimerOutcome::Success | ApplicationTimerOutcome::Queued => {
                    HandlerOutcome::Success
                }
                ApplicationTimerOutcome::Permanent => HandlerOutcome::Permanent,
                ApplicationTimerOutcome::Transient { defer } => {
                    harness.decider.set_next(defer);
                    HandlerOutcome::Transient
                }
            },
            TimerTraceEvent::DeferredTimer(e) => match e.outcome {
                DeferredTimerOutcome::Success => HandlerOutcome::Success,
                DeferredTimerOutcome::Permanent => HandlerOutcome::Permanent,
                DeferredTimerOutcome::Transient => HandlerOutcome::Transient,
            },
        };
        harness.inner_handler.set_outcome(outcome);
        let (timer, committed, _) = RecordingTimer::new(trigger.clone());
        EventHandler::on_timer(&handler, context.clone(), timer, DemandType::Normal).await;
        let consumed = phase.take_consumed();
        let head = harness.store.get_next_deferred_timer(context.key()).await?;
        let covered_at_settle = harness.store.is_deferred(context.key()).await?.is_none()
            || !context.active_deferred_timers().is_empty();
        let committed = committed.load(Ordering::SeqCst) != 0;
        // A permanent queue read error stops the owner before it can settle a
        // reload.
        let consumed = if kind == TimerType::DeferredTimer
            && matches!(fault, Some(Fault::Store(StoreOp::GetNext, _)))
            && consumed == Some(FaultKind::Permanent)
        {
            ensure!(!committed, "a failed queue read committed the reload");
            Some(FaultKind::Terminal)
        } else {
            consumed
        };
        // A committed trigger that the dispatch did not re-arm never fires
        // again.
        if committed && let Some(time) = phase.fired() {
            context
                .active_timers
                .lock()
                .retain(|entry| *entry != (time, TimerType::DeferredTimer));
        }
        let position = |row: Selected| i64::from(i32::from(row.trigger.time));
        passes.push(Pass {
            consumed,
            committed,
            covered_at_settle,
            before: before.map(position),
            head: head.map(position),
            discards: matches!(outcome, HandlerOutcome::Permanent),
        });
        if committed {
            break;
        }
        if matches!(fault, Some(Fault::Revoke(_))) {
            phase.reassign();
        }
    }

    if let Some(op) = harness.failable_store.next_fault.take_uncovered() {
        bail!("{op:?} left a non-empty queue without a retry timer that fires again");
    }
    Ok(passes)
}

/// Every settlement preserves coverage. A committed source leaves the key's
/// queue empty or its timer live, unless the consumed fault was permanent.
/// Every queue write leaves a retry timer that fires again. A consumed
/// permanent fault commits unless the reload cannot read the queue.
/// The trace uses the real retry handler and the real
/// settle boundary, under store faults, timer faults, lost timers, and
/// revocation after the n-th call.
#[quickcheck]
fn prop_settlement_preserves_coverage(trace: FaultedTrace) -> TestResult {
    let mut skipped = 0;
    let trace_log = format!("{trace:?}");
    let event_count = trace.trace.events.len();
    let result = paused(async {
        let harness = TestHarness::for_keys(trace.trace.key_count)?;
        let mut stranded = vec![false; trace.trace.key_count];
        for (event, fault) in trace.trace.events.iter().zip(trace.faults) {
            let passes = harness.execute_faulted(event, fault).await?;
            verify_passes(&passes)
                .wrap_err_with(|| format!("Event: {event:?}; fault: {fault:?}"))?;
            if passes.is_empty() {
                // A skipped event leaves the flag unchanged, because nothing
                // ran on the key.
                skipped += 1;
            } else {
                let index = match event {
                    TimerTraceEvent::ApplicationTimer(e) => e.key_idx,
                    TimerTraceEvent::DeferredTimer(e) => e.key_idx,
                };
                // A permanent timer error exempts the key: the settle boundary
                // commits the rejection, so the queue keeps its head with no
                // timer.
                stranded[index] = passes
                    .iter()
                    .any(|pass| pass.consumed == Some(FaultKind::Permanent));
            }
            for (index, stranded) in stranded.iter().enumerate() {
                let deferred = harness
                    .store
                    .is_deferred(harness.contexts[index].key())
                    .await?
                    .is_some();
                ensure!(
                    *stranded
                        || !deferred
                        || !harness.contexts[index].active_deferred_timers().is_empty(),
                    "Key {index} has a queue without a timer; event: {event:?}; fault: {fault:?}; \
                     passes: {passes:?}; skipped: {skipped}"
                );
            }
        }
        Ok(())
    });
    match result {
        Ok(()) if skipped == event_count => TestResult::discard(),
        Ok(()) => TestResult::passed(),
        Err(error) => {
            TestResult::error(format!("{error:?}; skipped: {skipped}; trace: {trace_log}"))
        }
    }
}

/// Records one successful timer operation.
pub(super) fn record_operation(
    context: &KeyedMockContext,
    operation: TimerOperation,
) -> Ready<Result<(), TimerError>> {
    context.inner.operations.lock().push(operation);
    ready(Ok(()))
}

/// A failed queue read cannot prove that the previous delivery can retire.
#[tokio::test]
async fn an_unreadable_queue_stops_the_owner() -> color_eyre::Result<()> {
    for kind in [FaultKind::Permanent, FaultKind::Terminal] {
        let harness = TestHarness::new()?;
        let key = harness.contexts[0].key();
        let time = CompactDateTime::from(1000_u32);
        let active = Trigger::for_testing(key.clone(), time, TimerType::Application);
        harness.store.defer_first_timer(&active).await?;
        let fault = &harness.failable_store.next_fault;
        fault.set(Some((StoreOp::GetNext, kind)));

        let (scope, trigger) = dispatch(key, Uuid::new_v4(), time);
        let context = MockEventContext::new().with_session(scope.handle());
        let (timer, committed, aborted) = RecordingTimer::new(trigger);
        let handler = retry(harness.handler.clone())?;
        EventHandler::on_timer(&handler, context, timer, DemandType::Normal).await;
        assert_eq!(fault.phase().take_consumed(), Some(kind));
        assert!(
            scope.handle().recovery_owns(),
            "the owner ignored a failed queue read"
        );
        assert_eq!(committed.load(Ordering::SeqCst), 0);
        assert_eq!(aborted.load(Ordering::SeqCst), 1);
        assert_eq!(harness.inner_handler.timer_calls(), [] as [Key; 0]);
        assert_eq!(harness.store.deferred_times(key).await?, [time]);
        scope.end().await;
    }
    Ok(())
}

/// The outer retry loop must never invoke the handler again with the old
/// retry after the slot move or the count write fails.
#[tokio::test(start_paused = true)]
async fn a_failed_retry_move_stops_dispatch() -> color_eyre::Result<()> {
    for fail_count in [true, false] {
        let harness = TestHarness::new()?;
        let key = harness.contexts[0].key();
        let time = CompactDateTime::from(1000_u32);
        let active = Trigger::for_testing(key.clone(), time, TimerType::Application);
        harness.store.defer_first_timer(&active).await?;
        harness.inner_handler.set_outcome(HandlerOutcome::Transient);

        let fired = CompactDateTime::from(1001_u32);
        let (scope, trigger) = dispatch(key, Uuid::new_v4(), fired);
        let context = MockEventContext::new().with_session(scope.handle());
        context
            .clear_and_schedule(fired, TimerType::DeferredTimer)
            .await?;
        let fault = &harness.failable_store.next_fault;
        let context = if fail_count {
            fault.set(Some((StoreOp::IncrementRetryCount, FaultKind::Transient)));
            context
        } else {
            context.with_timer_failures(1, ErrorCategory::Transient)
        };

        let (timer, committed, aborted) = RecordingTimer::new(trigger);
        let handler = retry(harness.handler.clone())?;
        EventHandler::on_timer(&handler, context.clone(), timer, DemandType::Normal).await;
        assert_eq!(
            harness.inner_handler.timer_calls(),
            slice::from_ref(key),
            "the stale retry ran the handler again"
        );
        assert!(
            scope.handle().recovery_owns(),
            "an uncertain retry stayed with the handler"
        );
        assert_eq!(committed.load(Ordering::SeqCst), 0);
        assert_eq!(aborted.load(Ordering::SeqCst), 1);
        assert_eq!(harness.store.deferred_times(key).await?, [time]);
        assert_eq!(harness.store.is_deferred(key).await?, Some(0));

        let retries = context.durable_scheduled(TimerType::DeferredTimer);
        assert_eq!(retries.len(), 1);
        if fail_count {
            assert_eq!(fault.phase().take_consumed(), Some(FaultKind::Transient));
            assert_ne!(
                retries,
                [fired],
                "the count write failed before the retry moved"
            );
        } else {
            assert_eq!(retries, [fired]);
        }
        scope.end().await;
    }
    Ok(())
}
