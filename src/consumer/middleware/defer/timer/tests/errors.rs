//! Error classification and failure policy for deferred timers.

use super::*;
use crate::cassandra::errors::CassandraStoreError;
use crate::consumer::middleware::defer::CassandraDeferStoreError;
use crate::consumer::middleware::defer::error::DeferError;
use crate::error::{ClassifyError, ErrorCategory};
use crate::loader::KafkaLoaderError;
use crate::tracing::init_test_logging;
use scylla::errors::ExecutionError;

#[test]
fn store_write_failure_retries_via_retry_middleware() {
    // This test verifies the error classification chain that enables the
    // composition where timer defer is inside message defer to work correctly.
    //
    // When a timer defer store operation fails with a transient error (e.g.,
    // Cassandra timeout), the error must:
    // 1. Be wrapped as DeferError::Store by TimerDeferHandler
    // 2. Classify as Transient (delegating to inner error classification)
    // 3. Enable MessageDeferHandler to catch and defer via message-based retry
    //
    // This test validates the classification chain using CassandraStoreError
    // which can produce transient errors (resource exhaustion, timeouts).
    init_test_logging();

    // Simulate a transient Cassandra error (no nodes available in plan)
    // This represents cluster unavailability during partitions or maintenance
    let execution_error = ExecutionError::EmptyPlan;
    let cassandra_store_error = CassandraStoreError::from(execution_error);

    // Verify Cassandra store error classifies as transient
    let cassandra_classification = cassandra_store_error.classify_error();
    assert!(
        matches!(cassandra_classification, ErrorCategory::Transient),
        "EmptyPlan should classify as transient"
    );

    // Wrap in CassandraDeferStoreError (unified error type)
    let timer_store_error = CassandraDeferStoreError::Cassandra(cassandra_store_error);
    assert!(
        matches!(timer_store_error.classify_error(), ErrorCategory::Transient),
        "CassandraDeferStoreError should delegate to inner Cassandra classification"
    );

    // Wrap in DeferError::Store (as TimerDeferHandler does)
    let defer_error: DeferError<CassandraDeferStoreError, OutcomeError, KafkaLoaderError> =
        DeferError::Store(timer_store_error);

    // Final verification: DeferError::Store classifies as transient
    assert!(
        matches!(defer_error.classify_error(), ErrorCategory::Transient),
        "DeferError::Store with transient Cassandra error should classify as transient, enabling \
         message defer middleware to handle via message-based retry"
    );

    // Verify permanent handler errors still propagate correctly
    let permanent_error: DeferError<CassandraDeferStoreError, OutcomeError, KafkaLoaderError> =
        DeferError::Handler(OutcomeError::Permanent);
    assert!(
        matches!(permanent_error.classify_error(), ErrorCategory::Permanent),
        "DeferError::Handler with permanent error should classify as permanent"
    );
}

#[test]
fn permanent_error_schedules_timer_for_next() -> color_eyre::Result<()> {
    // When a permanent error occurs during deferred timer retry, the queue
    // advances and a DeferredTimer is scheduled for the NEXT timer.
    //
    // The queue advances (timer removed, next timer scheduled if any), then the
    // error is wrapped in DeferError::Handler and propagated.
    init_test_logging();

    TEST_RUNTIME.block_on(async {
        let harness = TestHarness::new()?;

        // First timer defers
        harness.inner_handler.set_outcome(HandlerOutcome::Transient);
        harness.decider.set_next(true);

        let trigger1 = TestHarness::create_trigger("perm-error-key", 1000);
        harness
            .dispatch(
                harness.context().clone(),
                trigger1.clone(),
                DemandType::Normal,
            )
            .await?;

        // Second timer queues behind first
        let trigger2 = TestHarness::create_trigger("perm-error-key", 2000);
        harness
            .dispatch(
                harness.context().clone(),
                trigger2.clone(),
                DemandType::Normal,
            )
            .await?;

        // Clear context to track new scheduling
        harness.context().clear_operations();

        // Retry fires with permanent failure
        harness.inner_handler.set_outcome(HandlerOutcome::Permanent);
        let retry_trigger = TestHarness::create_deferred_timer_trigger("perm-error-key", 1001);
        let result = harness
            .dispatch(harness.context().clone(), retry_trigger, DemandType::Normal)
            .await;

        // Should fail (permanent errors propagate)
        assert!(
            result.is_err(),
            "Permanent error should propagate after queue advancement"
        );

        // Retry count resets to 0 for the next timer in queue.
        assert_eq!(
            harness.get_retry_count("perm-error-key").await?,
            Some(0),
            "Retry count should be reset for next timer"
        );

        // DeferredTimer should be scheduled for the NEXT timer in queue
        assert!(
            harness.has_deferred_timer(),
            "DeferredTimer should be scheduled for next timer after permanent error"
        );

        // Verify the next timer can now be processed (first timer was removed)
        harness.context().clear_operations();
        harness.inner_handler.set_outcome(HandlerOutcome::Success);
        let retry_trigger2 = TestHarness::create_deferred_timer_trigger("perm-error-key", 2001);
        let result = harness
            .dispatch(
                harness.context().clone(),
                retry_trigger2,
                DemandType::Normal,
            )
            .await;

        // Should succeed (second timer was next in queue)
        assert!(
            result.is_ok(),
            "Second timer should succeed after advancement"
        );

        // Key should no longer be deferred (queue is now empty)
        let retry_count = harness.get_retry_count("perm-error-key").await?;
        assert!(
            retry_count.is_none(),
            "Key should not be deferred after queue empties"
        );

        Ok(())
    })
}

#[test]
fn permanent_error_propagates_wrapped() -> color_eyre::Result<()> {
    // Permanent errors are properly wrapped in DeferError::Handler and
    // propagated up the middleware stack for observability.
    //
    // The CommittingHandler at the top of the stack calls on_timer_error() for
    // observability (logging, metrics) and commits the timer (marking it as
    // processed).
    init_test_logging();

    TEST_RUNTIME.block_on(async {
        let harness = TestHarness::new()?;

        // Defer a timer
        harness.inner_handler.set_outcome(HandlerOutcome::Transient);
        harness.decider.set_next(true);

        let trigger = TestHarness::create_trigger("propagate-key", 1000);
        harness
            .dispatch(
                harness.context().clone(),
                trigger.clone(),
                DemandType::Normal,
            )
            .await?;

        // Retry fires with permanent failure
        harness.inner_handler.set_outcome(HandlerOutcome::Permanent);
        let retry_trigger = TestHarness::create_deferred_timer_trigger("propagate-key", 1001);
        let result = harness
            .dispatch(harness.context().clone(), retry_trigger, DemandType::Normal)
            .await;

        // Should be DeferError::Handler wrapping the permanent error
        let err = result
            .err()
            .ok_or_else(|| color_eyre::eyre::eyre!("Expected error"))?;
        assert!(
            matches!(err, DeferError::Handler(_)),
            "Error should be wrapped in DeferError::Handler, got: {err:?}"
        );

        // Verify the error classifies as Permanent
        assert!(
            matches!(err.classify_error(), ErrorCategory::Permanent),
            "Wrapped error should classify as Permanent"
        );

        // The queue should have advanced (timer removed)
        let retry_count = harness.get_retry_count("propagate-key").await?;
        assert!(
            retry_count.is_none(),
            "Queue should be empty after permanent error on single timer"
        );

        Ok(())
    })
}

#[test]
fn disabled_config_propagates_errors_no_deferral() -> color_eyre::Result<()> {
    // When `enabled: false`, transient errors propagate to the caller instead
    // of being absorbed by deferral. No deferral occurs.
    //
    // New failures propagate to retry middleware (no deferral for either
    // messages or timers).
    init_test_logging();

    TEST_RUNTIME.block_on(async {
        // Create harness with disabled configuration
        let harness = TestHarness::with_enabled(false)?;

        // Set handler to return transient error
        harness.inner_handler.set_outcome(HandlerOutcome::Transient);
        // Decider would say yes, but config.enabled=false takes precedence
        harness.decider.set_next(true);

        let trigger = TestHarness::create_trigger("disabled-test-key", 1000);
        let result = harness
            .dispatch(
                harness.context().clone(),
                trigger.clone(),
                DemandType::Normal,
            )
            .await;

        // Should fail - error propagates instead of being absorbed
        assert!(
            result.is_err(),
            "With enabled=false, transient error should propagate"
        );

        // Verify it's a Handler error (the transient error wrapped)
        let err = result
            .err()
            .ok_or_else(|| color_eyre::eyre::eyre!("Expected error"))?;
        assert!(
            matches!(err, DeferError::Handler(_)),
            "Error should be DeferError::Handler containing the transient error"
        );

        // Key should NOT be deferred
        let retry_count = harness.get_retry_count("disabled-test-key").await?;
        assert!(
            retry_count.is_none(),
            "Key should NOT be deferred when config.enabled=false"
        );

        // No DeferredTimer should be scheduled
        assert!(
            !harness.has_deferred_timer(),
            "No DeferredTimer should be scheduled when disabled"
        );

        // Inner handler should have been called exactly once
        assert_eq!(
            harness.inner_handler.timer_calls().len(),
            1,
            "Inner handler should be called once"
        );

        Ok(())
    })
}
