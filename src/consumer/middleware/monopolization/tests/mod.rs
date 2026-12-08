use super::*;
use crate::Partition;
use crate::consumer::DemandType;
use crate::consumer::middleware::tests::test_support::{ScriptedHandler, TestError};
use crate::consumer::middleware::{FallibleHandlerProvider, HandlerMiddleware};
use crate::telemetry::event::{Data, KeyEvent, KeyState, TelemetryEvent};
use crate::tracing::init_test_logging;
use color_eyre::Result;
use color_eyre::eyre::eyre;
use quickcheck::QuickCheck;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::broadcast;
use tokio::time::sleep;

mod case;

use case::{NANOS_PER_MS, TEST_PARTITION, TEST_TOPIC, interval_set, seeded};
pub(crate) use case::{WindowedCase, key};

#[derive(Clone)]
struct MockProvider {
    handler: ScriptedHandler,
}

impl FallibleHandlerProvider for MockProvider {
    type Handler = ScriptedHandler;

    fn handler_for_partition(&self, _topic: Topic, _partition: Partition) -> Self::Handler {
        self.handler.clone()
    }
}

fn test_tp_key(key: &str) -> TopicPartitionKey {
    TopicPartitionKey::new(TEST_TOPIC.into(), TEST_PARTITION, key.into())
}

fn create_key_event(
    topic: Topic,
    partition: Partition,
    key: Key,
    state: KeyState,
    timestamp: Instant,
) -> TelemetryEvent {
    TelemetryEvent {
        timestamp,
        topic,
        partition,
        data: Arc::new(Data::Key(KeyEvent {
            key,
            demand_type: DemandType::Normal,
            state,
        })),
    }
}

/// Property body: for every key, `check_monopolization` rejects exactly when
/// the model does, and keys never observe each other's intervals.
fn matches_model(case: &WindowedCase) -> bool {
    let reference = Instant::now();
    let handler = case.handler(ScriptedHandler::success(), reference);
    let now = reference + case.elapsed();
    (0..case.keys()).all(|index| {
        handler.check_monopolization(&key(index), now).is_some() == case.monopolized(index)
    })
}

#[test]
fn check_monopolization_matches_windowed_overlap_model() {
    init_test_logging();
    // Iteration count comes from the `QUICKCHECK_TESTS` env var.
    let property = |case: WindowedCase| matches_model(&case);
    QuickCheck::new().quickcheck(property as fn(WindowedCase) -> bool);
}

/// Pins the strict `>` in `check_monopolization`: occupancy of exactly
/// `threshold * window` is not monopolizing; one more nanosecond is.
#[test]
fn exact_threshold_occupancy_is_not_monopolizing() -> Result<()> {
    let handler = seeded(
        ScriptedHandler::success(),
        0.9_f64,
        Duration::from_secs(100),
        Instant::now(),
    );
    let tp_key = test_tp_key("exact-threshold");
    let now = handler.reference_instant + Duration::from_secs(100);
    let ninety_secs = Duration::from_secs(90).as_nanos() as u64;
    let key_intervals = handler
        .key_intervals
        .as_ref()
        .ok_or_else(|| eyre!("seeded handler must have a key cache"))?;

    let exact = interval_set(&[(0_u64, ninety_secs)]).ok_or_else(|| eyre!("non-empty pairs"))?;
    key_intervals.insert(tp_key.clone(), Arc::new(exact));
    assert!(
        handler.check_monopolization(&tp_key, now).is_none(),
        "exactly 90% of the window must pass (threshold is strict >, not >=)"
    );

    let just_above =
        interval_set(&[(0_u64, ninety_secs + 1_u64)]).ok_or_else(|| eyre!("non-empty pairs"))?;
    key_intervals.insert(tp_key.clone(), Arc::new(just_above));
    assert!(
        handler.check_monopolization(&tp_key, now).is_some(),
        "one nanosecond above 90% must reject"
    );

    Ok(())
}

#[test]
fn test_configuration_validation() -> Result<()> {
    let config = MonopolizationConfiguration::builder()
        .monopolization_threshold(1.5)
        .build()?;

    assert!(config.validate().is_err(), "Should reject threshold > 1.0");

    let config = MonopolizationConfiguration::builder().build()?;
    assert!(config.validate().is_ok(), "Should accept valid defaults");

    Ok(())
}

#[test]
fn disabled_middleware_retains_no_key_cache() -> Result<()> {
    let telemetry = Telemetry::new();

    let config = MonopolizationConfiguration::builder()
        .enabled(false)
        .build()?;

    let middleware = MonopolizationMiddleware::new(&config, &telemetry)?;
    assert!(
        middleware.key_intervals.is_none(),
        "disabled middleware must not allocate a key cache"
    );

    Ok(())
}

#[test]
fn test_monopolization_error_classification() {
    let error: MonopolizationError<TestError> = MonopolizationError::Monopolization {
        topic: "test-topic".into(),
        partition: 0,
        key: "test-key".into(),
        percentage: 95.0,
        threshold: 90.0,
        window: Duration::from_mins(5),
    };

    assert!(
        matches!(error.classify_error(), ErrorCategory::Transient),
        "Monopolization errors should be transient (retry later when key is no longer \
         monopolizing)"
    );
}

#[test]
fn test_monopolization_error_message() {
    let error: MonopolizationError<TestError> = MonopolizationError::Monopolization {
        topic: "orders".into(),
        partition: 3,
        key: "user-12345".into(),
        percentage: 95.5,
        threshold: 90.0,
        window: Duration::from_mins(5),
    };

    let message = error.to_string();
    assert!(
        message.contains("user-12345"),
        "Error should include the key"
    );
    assert!(
        message.contains("orders:3"),
        "Error should include topic:partition"
    );
    assert!(
        message.contains("95.5%"),
        "Error should include the actual percentage"
    );
    assert!(message.contains("90.0%"), "Error should include threshold");
    assert!(
        message.contains("5m"),
        "Error should include window duration in human-readable format"
    );
    assert!(
        message.contains("preventing other keys from being processed efficiently"),
        "Error should include helpful explanation"
    );
}

/// `run_event_loop` trims a key's stored intervals to the rolling window on
/// every completion event, bounding per-key memory.
///
/// Driven directly: the events are buffered in the channel, the sender is
/// dropped, and the loop is awaited to completion — it drains every event and
/// exits on channel close, so awaiting it IS the synchronization.
#[tokio::test]
async fn window_sliding_removes_old_intervals() -> Result<()> {
    init_test_logging();

    let reference = Instant::now();
    let key_intervals = Arc::new(Cache::new(16_usize));
    let window = Duration::from_secs(10);
    let tp_key = test_tp_key("test-key");
    let (tx, rx) = broadcast::channel(8_usize);

    // First execution occupies [0s, 9.1s]; the second runs [20.1s, 20.2s].
    // The completion at 20.2s trims everything before the window start
    // (10.2s), leaving only the second interval.
    for (state, at_ms) in [
        (KeyState::HandlerInvoked, 0_u64),
        (KeyState::HandlerSucceeded, 9_100_u64),
        (KeyState::HandlerInvoked, 20_100_u64),
        (KeyState::HandlerSucceeded, 20_200_u64),
    ] {
        tx.send(create_key_event(
            TEST_TOPIC.into(),
            TEST_PARTITION,
            tp_key.key.clone(),
            state,
            reference + Duration::from_millis(at_ms),
        ))
        .map_err(|_| eyre!("event loop receiver dropped"))?;
    }
    drop(tx);
    run_event_loop(reference, Arc::clone(&key_intervals), window, rx).await;

    let intervals = key_intervals
        .get(&tp_key)
        .ok_or_else(|| eyre!("expected a trimmed interval set for the key"))?;
    let stored: Vec<(u64, u64)> = intervals
        .iter()
        .map(|iv| (iv.lower(), iv.upper()))
        .collect();
    assert_eq!(
        stored,
        vec![(20_100_u64 * NANOS_PER_MS, 20_200_u64 * NANOS_PER_MS)],
        "completion must trim intervals outside the rolling window"
    );

    Ok(())
}

/// End-to-end through `MonopolizationMiddleware::new`'s spawned telemetry
/// loop: `HandlerInvoked` opens an interval reaching the far future (the key
/// reads as monopolizing arbitrarily far ahead), and the completion event
/// closes it at the completion timestamp (far-future checks come back clean).
#[tokio::test(start_paused = true)]
async fn open_interval_closed_on_completion() -> Result<()> {
    init_test_logging();

    let telemetry = Telemetry::new();
    let config = MonopolizationConfiguration::builder()
        .window_duration(Duration::from_secs(100))
        .build()?;
    let middleware = MonopolizationMiddleware::new(&config, &telemetry)?;
    let provider = middleware.with_provider(MockProvider {
        handler: ScriptedHandler::success(),
    });
    let handler = provider.handler_for_partition(TEST_TOPIC.into(), TEST_PARTITION);

    let tp_key = test_tp_key("test-key");
    let start = handler.reference_instant;
    let end = start + Duration::from_secs(50);
    let far_future = end + Duration::from_secs(1_000);

    telemetry.test_emit(create_key_event(
        TEST_TOPIC.into(),
        TEST_PARTITION,
        tp_key.key.clone(),
        KeyState::HandlerInvoked,
        start,
    ));
    drain_telemetry().await;

    assert!(
        handler.check_monopolization(&tp_key, far_future).is_some(),
        "an open interval extends to the far future, so the key reads as monopolizing there"
    );

    telemetry.test_emit(create_key_event(
        TEST_TOPIC.into(),
        TEST_PARTITION,
        tp_key.key.clone(),
        KeyState::HandlerSucceeded,
        end,
    ));
    drain_telemetry().await;

    assert!(
        handler.check_monopolization(&tp_key, far_future).is_none(),
        "completion must close the interval at the completion time, not leave it open"
    );
    assert!(
        handler.check_monopolization(&tp_key, end).is_none(),
        "50s of a 100s window is below the 90% threshold"
    );

    Ok(())
}

/// Deterministic barrier for the spawned telemetry loop: under paused time,
/// tokio only advances the clock once every task is idle, so this virtual
/// sleep resumes only after the loop has drained all pending events — it is
/// never a wall-clock wait.
async fn drain_telemetry() {
    sleep(Duration::from_millis(1)).await;
}

/// The settlement classification table: inner-ran rows delegate; the
/// pre-inner admission rejection is `Bypassed`. Delegation is proven against
/// a `Bypassed`-classifying probe.
#[test]
fn settlement_classification_table() {
    use crate::consumer::middleware::tests::test_support::BypassedHandler;
    use crate::consumer::middleware::{Settlement, SettlementHandler};

    type Subject = MonopolizationHandler<ScriptedHandler>;
    type Probe = MonopolizationHandler<BypassedHandler>;
    type Err_ = MonopolizationError<TestError>;

    fn monopolization() -> Err_ {
        MonopolizationError::Monopolization {
            topic: TEST_TOPIC.into(),
            partition: TEST_PARTITION,
            key: Arc::from("key"),
            percentage: 99.0_f64,
            threshold: 90.0_f64,
            window: Duration::from_mins(1),
        }
    }

    let rows: Vec<(&str, Result<(), Err_>, Settlement)> = vec![
        (
            "Ok delegates to the leaf's Final",
            Ok(()),
            Settlement::Final,
        ),
        (
            "Handler delegates to the leaf's Final",
            Err(MonopolizationError::Handler(TestError(
                ErrorCategory::Permanent,
            ))),
            Settlement::Final,
        ),
        (
            "Monopolization (pre-inner admission) is Bypassed",
            Err(monopolization()),
            Settlement::Bypassed,
        ),
    ];
    for (label, result, expected) in rows {
        assert_eq!(Subject::settlement(result.as_ref()), expected, "{label}");
    }

    // Delegation proof: over a Bypassed-classifying inner the delegating
    // rows stay Bypassed.
    let ok: Result<(), Err_> = Ok(());
    assert_eq!(Probe::settlement(ok.as_ref()), Settlement::Bypassed);
    let inner_err: Result<(), Err_> = Err(MonopolizationError::Handler(TestError(
        ErrorCategory::Permanent,
    )));
    assert_eq!(Probe::settlement(inner_err.as_ref()), Settlement::Bypassed);
}
