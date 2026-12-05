//! The timer events of the telemetry middleware.

use super::*;

#[tokio::test]
async fn on_timer_success_emits_timer_dispatched_and_succeeded() {
    let telemetry = Telemetry::new();
    let mut rx = telemetry.subscribe();
    let handler = ScriptedHandler::success();
    let telemetry_handler = telemetry_handler(&telemetry, handler);
    let context = MockEventContext::new();
    let trigger = create_test_trigger_with("timer-key", 5000, TimerType::Application);

    let _ = telemetry_handler
        .on_timer(context, trigger, DemandType::Normal)
        .await;

    let events = collect_events(&mut rx);

    let dispatched = events.iter().find_map(|e| match &*e.data {
        Data::Timer(
            t @ TimerTelemetryEvent {
                event_type: TimerEventType::Dispatched { .. },
                ..
            },
        ) => Some(t),
        _ => None,
    });
    let succeeded = events.iter().find_map(|e| match &*e.data {
        Data::Timer(
            t @ TimerTelemetryEvent {
                event_type: TimerEventType::Succeeded { .. },
                ..
            },
        ) => Some(t),
        _ => None,
    });

    assert!(dispatched.is_some(), "Should emit Timer(Dispatched)");
    assert!(succeeded.is_some(), "Should emit Timer(Succeeded)");

    let d = dispatched.as_ref();
    assert_eq!(d.map(|t| t.key.as_ref()), Some("timer-key"));
    assert_eq!(
        d.map(|t| t.scheduled_time),
        Some(CompactDateTime::from(5000_u32))
    );
    assert_eq!(d.map(|t| t.timer_type), Some(TimerType::Application));
}

#[tokio::test]
async fn on_timer_failure_emits_timer_failed_with_error_fields() {
    let telemetry = Telemetry::new();
    let mut rx = telemetry.subscribe();
    let handler = ScriptedHandler::always_failing(ErrorCategory::Transient);
    let telemetry_handler = telemetry_handler(&telemetry, handler);
    let context = MockEventContext::new();
    let trigger = create_test_trigger_with("fail-timer", 9000, TimerType::DeferredMessage);

    let _ = telemetry_handler
        .on_timer(context, trigger, DemandType::Failure { retry: 1 })
        .await;

    let events = collect_events(&mut rx);

    let failed = events.iter().find_map(|e| match &*e.data {
        Data::Timer(
            t @ TimerTelemetryEvent {
                event_type: TimerEventType::Failed { .. },
                ..
            },
        ) => Some(t),
        _ => None,
    });

    assert!(failed.is_some(), "Should emit Timer(Failed)");
    let f = failed.as_ref();
    assert_eq!(f.map(|t| t.key.as_ref()), Some("fail-timer"));
    assert!(
        matches!(
            f.map(|t| &t.event_type),
            Some(TimerEventType::Failed {
                demand_type: DemandType::Failure { retry: 1 },
                error_category: ErrorCategory::Transient,
                ..
            })
        ),
        "Failed should have correct demand_type and error_category"
    );
    if let Some(TimerEventType::Failed { exception, .. }) = f.map(|t| &t.event_type) {
        assert!(!exception.is_empty(), "exception should be non-empty");
    }
}
