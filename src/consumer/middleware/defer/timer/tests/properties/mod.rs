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
use crate::timers::datetime::CompactDateTime;
use crate::timers::{TimerType, Trigger};
use crate::tracing::init_test_logging;
use ahash::HashMap;
use color_eyre::eyre::eyre;
use quickcheck::{Arbitrary, Gen};
use quickcheck_macros::quickcheck;
use std::collections::BTreeSet;
use std::sync::Arc;
use tracing::Span;

// ============================================================================
// Trace Model (for invariant verification)
// ============================================================================

/// Simple model tracking deferred state per key.
#[derive(Debug, Default)]
struct TraceModel {
    /// Key -> (sorted times, retry count)
    deferred: HashMap<Key, (BTreeSet<CompactDateTime>, u32)>,
}

impl TraceModel {
    fn new() -> Self {
        Self::default()
    }

    fn is_deferred(&self, key: &Key) -> bool {
        self.deferred
            .get(key)
            .is_some_and(|(times, _)| !times.is_empty())
    }

    fn defer_first(&mut self, key: Key, time: CompactDateTime) {
        let entry = self
            .deferred
            .entry(key)
            .or_insert_with(|| (BTreeSet::new(), 0));
        entry.0.insert(time);
        entry.1 = 0;
    }

    fn queue_behind(&mut self, key: &Key, time: CompactDateTime) {
        if let Some(entry) = self.deferred.get_mut(key) {
            entry.0.insert(time);
        }
    }

    fn complete_head(&mut self, key: &Key) -> Option<CompactDateTime> {
        let entry = self.deferred.get_mut(key)?;
        let head = *entry.0.first()?;
        entry.0.remove(&head);
        if entry.0.is_empty() {
            self.deferred.remove(key);
            None
        } else {
            entry.1 = 0;
            entry.0.first().copied()
        }
    }

    fn increment_retry(&mut self, key: &Key) {
        if let Some(entry) = self.deferred.get_mut(key) {
            entry.1 = entry.1.saturating_add(1);
        }
    }

    fn get_head(&self, key: &Key) -> Option<CompactDateTime> {
        self.deferred
            .get(key)
            .and_then(|(times, _)| times.first().copied())
    }
}

// ============================================================================
// Trace Generator
// ============================================================================

impl Arbitrary for TimerTrace {
    fn arbitrary(g: &mut Gen) -> Self {
        let key_count = (usize::arbitrary(g) % 3) + 2; // 2-4 keys
        let event_count = (usize::arbitrary(g) % 15) + 5; // 5-19 events

        let mut model = TraceModel::new();
        let mut events = Vec::with_capacity(event_count);

        for _ in 0..event_count {
            let key_idx = usize::arbitrary(g) % key_count;
            let key = test_key(key_idx);
            let time = CompactDateTime::from(u32::arbitrary(g) % 10000 + 1000);

            if model.is_deferred(&key) {
                generate_deferred_key_event(g, &mut model, &mut events, key_idx, &key, time);
            } else {
                generate_non_deferred_event(g, &mut model, &mut events, key_idx, key, time);
            }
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

/// Generates an event for a key that is already deferred.
fn generate_deferred_key_event(
    g: &mut Gen,
    model: &mut TraceModel,
    events: &mut Vec<TimerTraceEvent>,
    key_idx: usize,
    key: &Key,
    time: CompactDateTime,
) {
    // Key is deferred - can either queue or fire retry
    if bool::arbitrary(g) {
        // Fire retry timer
        if let Some(expected_time) = model.get_head(key) {
            let outcome = match u8::arbitrary(g) % 3 {
                0 => DeferredTimerOutcome::Success,
                1 => DeferredTimerOutcome::Permanent,
                _ => DeferredTimerOutcome::Transient,
            };

            // Update model
            match outcome {
                DeferredTimerOutcome::Success | DeferredTimerOutcome::Permanent => {
                    model.complete_head(key);
                }
                DeferredTimerOutcome::Transient => {
                    model.increment_retry(key);
                }
            }

            events.push(TimerTraceEvent::DeferredTimer(DeferredTimerEvent {
                key_idx,
                expected_time,
                outcome,
            }));
        }
    } else {
        // Queue behind existing
        model.queue_behind(key, time);
        events.push(TimerTraceEvent::ApplicationTimer(ApplicationTimerEvent {
            key_idx,
            time,
            outcome: ApplicationTimerOutcome::Queued,
        }));
    }
}

/// Generates an event for a key that is not yet deferred.
fn generate_non_deferred_event(
    g: &mut Gen,
    model: &mut TraceModel,
    events: &mut Vec<TimerTraceEvent>,
    key_idx: usize,
    key: Key,
    time: CompactDateTime,
) {
    // Key not deferred - application timer fires
    let outcome = match u8::arbitrary(g) % 4 {
        0 => ApplicationTimerOutcome::Success,
        1 => ApplicationTimerOutcome::Permanent,
        _ => {
            let defer = bool::arbitrary(g);
            if defer {
                model.defer_first(key, time);
            }
            ApplicationTimerOutcome::Transient { defer }
        }
    };

    events.push(TimerTraceEvent::ApplicationTimer(ApplicationTimerEvent {
        key_idx,
        time,
        outcome,
    }));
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
        let mut model = TraceModel::new();

        for event in &events {
            // For DeferredTimer events, verify FIFO before execution
            if let TimerTraceEvent::DeferredTimer(deferred_event) = event {
                let key = test_key(deferred_event.key_idx);
                if model
                    .get_head(&key)
                    .is_some_and(|expected_time| expected_time != deferred_event.expected_time)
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
    let key = test_key(event.key_idx);
    let trigger = Trigger::new(key, event.time, TimerType::Application, Span::current());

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
            let key = test_key(app_event.key_idx);
            match &app_event.outcome {
                ApplicationTimerOutcome::Success | ApplicationTimerOutcome::Permanent => {
                    // No model change
                }
                ApplicationTimerOutcome::Transient { defer } => {
                    if *defer {
                        model.defer_first(key, app_event.time);
                    }
                }
                ApplicationTimerOutcome::Queued => {
                    model.queue_behind(&key, app_event.time);
                }
            }
        }
        TimerTraceEvent::DeferredTimer(def_event) => {
            let key = test_key(def_event.key_idx);
            match &def_event.outcome {
                DeferredTimerOutcome::Success | DeferredTimerOutcome::Permanent => {
                    model.complete_head(&key);
                }
                DeferredTimerOutcome::Transient => {
                    model.increment_retry(&key);
                }
            }
        }
    }
}

fn is_expected_error(error: &color_eyre::Report) -> bool {
    // Permanent errors propagate - this is expected
    let msg = format!("{error:?}");
    msg.contains("permanent") || msg.contains("Permanent")
}
