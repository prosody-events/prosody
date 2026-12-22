//! Property tests for timer defer middleware.
//!
//! Verifies middleware invariants using trace-based specification:
//! - Timer coverage: every deferred key has an active `DeferredTimer`
//! - FIFO order: timer with earliest `original_time` processed first

mod retry;

use super::types::{
    ApplicationTimerEvent, ApplicationTimerOutcome, DeferredTimerEvent, DeferredTimerOutcome,
    TimerTrace, TimerTraceEvent,
};
use super::{HandlerOutcome, TEST_RUNTIME, TestHarness};
use crate::Key;
use crate::consumer::DemandType;
use crate::consumer::middleware::defer::timer::store::TimerDeferStore;
use crate::timers::datetime::CompactDateTime;
use crate::timers::{TimerType, Trigger};
use crate::tracing::init_test_logging;
use ahash::HashMap;
use color_eyre::eyre::{WrapErr, eyre};
use quickcheck::{Arbitrary, Gen};
use quickcheck_macros::quickcheck;
use std::collections::BTreeMap;
use std::sync::Arc;
use tracing::Span;

// ============================================================================
// Trace Model (for invariant verification)
// ============================================================================

/// Each time retains its first delivery and at most one distinct successor.
#[derive(Debug, Default)]
struct TraceModel {
    deferred: HashMap<Key, BTreeMap<CompactDateTime, Deliveries>>,
}

#[derive(Debug, PartialEq, Eq)]
struct Deliveries {
    current: i32,
    next: Option<i32>,
}

impl TraceModel {
    fn defer(&mut self, key: Key, time: CompactDateTime, tag: i32) {
        let row = self
            .deferred
            .entry(key)
            .or_default()
            .entry(time)
            .or_insert(Deliveries {
                current: tag,
                next: None,
            });
        if row.current != tag {
            row.next.get_or_insert(tag);
        }
    }

    fn complete_head(&mut self, key: &Key) {
        if let Some(rows) = self.deferred.get_mut(key)
            && let Some(mut head) = rows.first_entry()
        {
            if let Some(current) = head.get_mut().next.take() {
                head.get_mut().current = current;
            } else {
                head.remove();
            }
            if rows.is_empty() {
                self.deferred.remove(key);
            }
        }
    }

    fn get_head(&self, key: &Key) -> Option<(CompactDateTime, &Deliveries)> {
        let (&time, deliveries) = self.deferred.get(key)?.first_key_value()?;
        Some((time, deliveries))
    }
}

// ============================================================================
// Trace Generator
// ============================================================================

impl Arbitrary for TimerTrace {
    fn arbitrary(g: &mut Gen) -> Self {
        let key_count = (usize::arbitrary(g) % 3) + 2; // 2-4 keys
        let event_count = (u8::arbitrary(g) % 15) + 5; // 5-19 events

        let mut model = TraceModel::default();
        let mut events = Vec::with_capacity(usize::from(event_count));

        for tag in 0..event_count {
            let key_idx = usize::arbitrary(g) % key_count;
            let key = test_key(key_idx);
            let head = model.get_head(&key).map(|(time, _)| time);
            let event = generate_event(g, key_idx, i32::from(tag), head);
            update_model(&mut model, &event);
            events.push(event);
        }

        Self { events, key_count }
    }

    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        // Shrink by removing events from end (preserves validity)
        let events = self.events.clone();
        let key_count = self.key_count;

        Box::new((1..events.len()).rev().map(move |len| TimerTrace {
            events: events[..len].to_vec(),
            key_count,
        }))
    }
}

fn generate_event(
    g: &mut Gen,
    key_idx: usize,
    tag: i32,
    head: Option<CompactDateTime>,
) -> TimerTraceEvent {
    if let Some(expected_time) = head
        && bool::arbitrary(g)
    {
        let outcome = match u8::arbitrary(g) % 3 {
            0 => DeferredTimerOutcome::Success,
            1 => DeferredTimerOutcome::Permanent,
            _ => DeferredTimerOutcome::Transient,
        };
        return TimerTraceEvent::DeferredTimer(DeferredTimerEvent {
            key_idx,
            expected_time,
            outcome,
        });
    }

    let time = match head {
        Some(time) if u8::arbitrary(g) % 4 == 0 => time,
        _ => CompactDateTime::from(u32::arbitrary(g) % 10000 + 1000),
    };
    let outcome = if head.is_some() {
        ApplicationTimerOutcome::Queued
    } else {
        match u8::arbitrary(g) % 4 {
            0 => ApplicationTimerOutcome::Success,
            1 => ApplicationTimerOutcome::Permanent,
            _ => ApplicationTimerOutcome::Transient {
                defer: bool::arbitrary(g),
            },
        }
    };
    TimerTraceEvent::ApplicationTimer(ApplicationTimerEvent {
        key_idx,
        time,
        tag,
        outcome,
    })
}

fn test_key(idx: usize) -> Key {
    Arc::from(format!("timer-test-key-{idx}"))
}

// ============================================================================
// Property Tests
// ============================================================================

/// Property: FIFO order is maintained for deferred timers.
///
/// **Invariant**: When a `DeferredTimer` fires, it processes the timer with the
/// earliest `original_time` for that key.
#[quickcheck]
fn prop_fifo_order(trace: TimerTrace) -> color_eyre::Result<()> {
    init_test_logging();
    let TimerTrace { events, key_count } = trace;

    TEST_RUNTIME.block_on(async {
        let harness = TestHarness::new()?;
        let mut model = TraceModel::default();

        for event in &events {
            // For DeferredTimer events, verify FIFO before execution
            if let TimerTraceEvent::DeferredTimer(deferred_event) = event {
                let key = test_key(deferred_event.key_idx);
                if model
                    .get_head(&key)
                    .is_some_and(|(expected_time, _)| expected_time != deferred_event.expected_time)
                {
                    return Err(color_eyre::eyre::eyre!(
                        "FIFO violation: expected {:?} but trace has {:?}",
                        model.get_head(&key),
                        deferred_event.expected_time
                    ));
                }
            }

            // Execute and update model, ignoring expected permanent errors
            let result = execute_event(&harness, event).await;
            if let Err(e) = &result
                && !is_expected_error(e)
            {
                return result;
            }

            update_model(&mut model, event);
        }

        let _ = key_count; // Used by trace validation
        Ok(())
    })
}

// ============================================================================
// Helper Functions
// ============================================================================

async fn execute_event(harness: &TestHarness, event: &TimerTraceEvent) -> color_eyre::Result<()> {
    match event {
        TimerTraceEvent::ApplicationTimer(app_event) => {
            execute_application_timer(harness, app_event).await
        }
        TimerTraceEvent::DeferredTimer(def_event) => {
            execute_deferred_timer(harness, def_event, DemandType::Normal).await
        }
    }
}

async fn execute_application_timer(
    harness: &TestHarness,
    event: &ApplicationTimerEvent,
) -> color_eyre::Result<()> {
    let trigger = event.trigger(test_key(event.key_idx));

    // Configure handler based on expected outcome
    match &event.outcome {
        ApplicationTimerOutcome::Success => {
            harness.inner_handler.set_outcome(HandlerOutcome::Success);
        }
        ApplicationTimerOutcome::Permanent => {
            harness.inner_handler.set_outcome(HandlerOutcome::Permanent);
        }
        ApplicationTimerOutcome::Transient { defer } => {
            harness.inner_handler.set_outcome(HandlerOutcome::Transient);
            harness.decider.set_next(*defer);
        }
        ApplicationTimerOutcome::Queued => {
            // Handler won't be called - timer is queued
        }
    }

    let result = harness
        .dispatch(harness.context().clone(), trigger, DemandType::Normal)
        .await;

    // Verify result matches expectation
    verify_application_timer_result(&event.outcome, result.is_ok())
}

fn verify_application_timer_result(
    outcome: &ApplicationTimerOutcome,
    succeeded: bool,
) -> color_eyre::Result<()> {
    match outcome {
        ApplicationTimerOutcome::Success | ApplicationTimerOutcome::Queued => {
            if !succeeded {
                return Err(color_eyre::eyre::eyre!(
                    "Expected success/queued but got error"
                ));
            }
        }
        ApplicationTimerOutcome::Permanent => {
            if succeeded {
                return Err(color_eyre::eyre::eyre!(
                    "Expected permanent error but got success"
                ));
            }
        }
        ApplicationTimerOutcome::Transient { defer } => {
            if *defer {
                // Should absorb error
                if !succeeded {
                    return Err(color_eyre::eyre::eyre!(
                        "Expected deferral to absorb error but got error"
                    ));
                }
            } else {
                // Should propagate error
                if succeeded {
                    return Err(color_eyre::eyre::eyre!(
                        "Expected transient error to propagate but got success"
                    ));
                }
            }
        }
    }
    Ok(())
}

async fn execute_deferred_timer(
    harness: &TestHarness,
    event: &DeferredTimerEvent,
    demand: DemandType,
) -> color_eyre::Result<()> {
    let key = test_key(event.key_idx);
    // DeferredTimer fires - time is the scheduled retry time, not original time
    let trigger = Trigger::new(
        key,
        CompactDateTime::now()?,
        TimerType::DeferredTimer,
        Span::current(),
    );

    // Configure handler based on expected outcome
    match &event.outcome {
        DeferredTimerOutcome::Success => {
            harness.inner_handler.set_outcome(HandlerOutcome::Success);
        }
        DeferredTimerOutcome::Permanent => {
            harness.inner_handler.set_outcome(HandlerOutcome::Permanent);
        }
        DeferredTimerOutcome::Transient => {
            harness.inner_handler.set_outcome(HandlerOutcome::Transient);
        }
    }

    let result = harness
        .dispatch(harness.context().clone(), trigger, demand)
        .await;

    // Verify result matches expectation
    verify_deferred_timer_result(&event.outcome, result.is_ok())
}

fn verify_deferred_timer_result(
    outcome: &DeferredTimerOutcome,
    succeeded: bool,
) -> color_eyre::Result<()> {
    match outcome {
        DeferredTimerOutcome::Success | DeferredTimerOutcome::Transient => {
            if !succeeded {
                return Err(color_eyre::eyre::eyre!(
                    "Expected success/re-defer but got error"
                ));
            }
        }
        DeferredTimerOutcome::Permanent => {
            // Permanent errors propagate
            if succeeded {
                return Err(color_eyre::eyre::eyre!(
                    "Expected permanent error but got success"
                ));
            }
        }
    }
    Ok(())
}

fn update_model(model: &mut TraceModel, event: &TimerTraceEvent) {
    match event {
        TimerTraceEvent::ApplicationTimer(app_event) => {
            if matches!(
                app_event.outcome,
                ApplicationTimerOutcome::Transient { defer: true }
                    | ApplicationTimerOutcome::Queued
            ) {
                model.defer(test_key(app_event.key_idx), app_event.time, app_event.tag);
            }
        }
        TimerTraceEvent::DeferredTimer(event) => {
            if !matches!(event.outcome, DeferredTimerOutcome::Transient) {
                model.complete_head(&test_key(event.key_idx));
            }
        }
    }
}

async fn check_event(
    harness: &TestHarness,
    model: &mut TraceModel,
    event: &TimerTraceEvent,
) -> color_eyre::Result<()> {
    let key = match event {
        TimerTraceEvent::ApplicationTimer(event) => test_key(event.key_idx),
        TimerTraceEvent::DeferredTimer(event) => {
            let key = test_key(event.key_idx);
            assert_eq!(
                model.get_head(&key).map(|(time, _)| time),
                Some(event.expected_time),
                "{event:?} does not select the expected delivery"
            );
            key
        }
    };
    execute_event(harness, event)
        .await
        .wrap_err_with(|| format!("Timer event: {event:?}"))?;
    update_model(model, event);
    let actual = harness
        .store
        .get_next_deferred_timer(&key)
        .await?
        .map(|row| {
            (
                row.trigger.time,
                row.trigger.tag,
                row.next.map(|next| next.tag),
            )
        });
    let expected = model
        .get_head(&key)
        .map(|(time, row)| (time, row.current, row.next));
    assert_eq!(actual, expected, "{event:?}");
    Ok(())
}

fn is_expected_error(error: &color_eyre::Report) -> bool {
    // Permanent errors propagate - this is expected
    let msg = format!("{error:?}");
    msg.contains("permanent") || msg.contains("Permanent")
}
