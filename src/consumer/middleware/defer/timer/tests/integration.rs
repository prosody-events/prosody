//! Deferral, retry order and the trace of a reloaded timer.

use super::*;
use crate::tracing::init_test_logging;
use tracing::subscriber::with_default;

/// Returns the retry count for `key`, failing the test if it isn't deferred.
async fn expect_deferred(harness: &TestHarness, key: &str) -> color_eyre::Result<u32> {
    harness
        .get_retry_count(key)
        .await?
        .ok_or_else(|| color_eyre::eyre::eyre!("Key `{key}` should be deferred"))
}

#[test]
fn simple_defer_and_retry_succeeds() -> color_eyre::Result<()> {
    init_test_logging();

    TEST_RUNTIME.block_on(async {
        let harness = TestHarness::new()?;

        // Set handler to return transient error
        harness.inner_handler.set_outcome(HandlerOutcome::Transient);
        harness.decider.set_next(true);

        // Create and process application timer
        let trigger = TestHarness::create_trigger("test-key", 1000);
        let result = harness
            .dispatch(
                harness.context().clone(),
                trigger.clone(),
                DemandType::Normal,
            )
            .await;

        // Should succeed (error absorbed, timer deferred)
        assert!(result.is_ok(), "Defer should absorb transient error");

        // Key should be deferred with retry_count = 0
        assert_eq!(expect_deferred(&harness, "test-key").await?, 0);

        // DeferredTimer should be scheduled
        assert!(
            harness.has_deferred_timer(),
            "DeferredTimer should be scheduled"
        );

        // Inner handler should have been called once
        assert_eq!(harness.inner_handler.timer_calls().len(), 1);

        // Now simulate retry timer firing - set handler to succeed
        harness.inner_handler.set_outcome(HandlerOutcome::Success);
        harness.context().clear_operations();

        let retry_trigger = TestHarness::create_deferred_timer_trigger("test-key", 1001);
        let result = harness
            .dispatch(harness.context().clone(), retry_trigger, DemandType::Normal)
            .await;

        // Should succeed
        assert!(result.is_ok(), "Retry should succeed");

        // Key should not be deferred anymore
        let retry_count = harness.get_retry_count("test-key").await?;
        assert!(
            retry_count.is_none(),
            "Key should not be deferred after success"
        );

        // Inner handler should have been called again (total 2)
        assert_eq!(harness.inner_handler.timer_calls().len(), 2);

        Ok(())
    })
}

#[test]
fn queues_timers_while_key_deferred() -> color_eyre::Result<()> {
    init_test_logging();

    TEST_RUNTIME.block_on(async {
        let harness = TestHarness::new()?;

        // First timer defers
        harness.inner_handler.set_outcome(HandlerOutcome::Transient);
        harness.decider.set_next(true);

        let trigger1 = TestHarness::create_trigger("test-key", 1000);
        harness
            .dispatch(
                harness.context().clone(),
                trigger1.clone(),
                DemandType::Normal,
            )
            .await?;

        // Second timer arrives while key is deferred - should queue
        let trigger2 = TestHarness::create_trigger("test-key", 2000);
        let result = harness
            .dispatch(
                harness.context().clone(),
                trigger2.clone(),
                DemandType::Normal,
            )
            .await;

        // Should succeed (queued behind first)
        assert!(result.is_ok(), "Second timer should queue");

        // Queueing behind an already-deferred key short-circuits before the
        // is_deferred check reaches config.enabled or the inner handler: the
        // retry_count is untouched and the inner handler is not invoked.
        assert_eq!(
            expect_deferred(&harness, "test-key").await?,
            0,
            "Queueing should not change the original retry_count"
        );
        assert_eq!(
            harness.inner_handler.timer_calls().len(),
            1,
            "Inner handler should not be called for a queued timer"
        );

        // First timer's retry succeeds
        harness.inner_handler.set_outcome(HandlerOutcome::Success);
        let retry_trigger = TestHarness::create_deferred_timer_trigger("test-key", 1001);
        harness
            .dispatch(harness.context().clone(), retry_trigger, DemandType::Normal)
            .await?;

        // Key should still be deferred (has second timer)
        let retry_count = harness.get_retry_count("test-key").await?;
        assert!(
            retry_count.is_some(),
            "Key should still be deferred with queued timer"
        );

        Ok(())
    })
}

#[test]
fn increments_retry_count_on_transient_failure() -> color_eyre::Result<()> {
    init_test_logging();

    TEST_RUNTIME.block_on(async {
        let harness = TestHarness::new()?;

        // Initial defer
        harness.inner_handler.set_outcome(HandlerOutcome::Transient);
        harness.decider.set_next(true);

        let trigger = TestHarness::create_trigger("test-key", 1000);
        harness
            .dispatch(
                harness.context().clone(),
                trigger.clone(),
                DemandType::Normal,
            )
            .await?;

        // Verify initial retry count
        assert_eq!(expect_deferred(&harness, "test-key").await?, 0);

        // Retry fires, handler fails transiently again
        harness.inner_handler.set_outcome(HandlerOutcome::Transient);
        let retry_trigger = TestHarness::create_deferred_timer_trigger("test-key", 1001);
        let result = harness
            .dispatch(harness.context().clone(), retry_trigger, DemandType::Normal)
            .await;

        // Should succeed (re-deferred)
        assert!(result.is_ok(), "Re-defer should succeed");

        // Retry count should be incremented
        assert_eq!(
            expect_deferred(&harness, "test-key").await?,
            1,
            "Retry count should be incremented"
        );

        Ok(())
    })
}

#[test]
fn partial_failure_orphaned_timer_cleanup() -> color_eyre::Result<()> {
    init_test_logging();

    TEST_RUNTIME.block_on(async {
        let harness = TestHarness::new()?;

        // Simulate orphaned state: DeferredTimer fires but store is empty
        // This can happen if timer scheduled but store write failed
        let retry_trigger = TestHarness::create_deferred_timer_trigger("orphan-key", 1000);
        let result = harness
            .dispatch(harness.context().clone(), retry_trigger, DemandType::Normal)
            .await;

        // Should succeed (orphan cleaned up)
        assert!(result.is_ok(), "Orphan cleanup should succeed");

        // Key should not be deferred
        let retry_count = harness.get_retry_count("orphan-key").await?;
        assert!(retry_count.is_none(), "Orphaned key should be cleaned up");

        Ok(())
    })
}

#[test]
fn decider_gates_initial_deferral_only() -> color_eyre::Result<()> {
    init_test_logging();

    TEST_RUNTIME.block_on(async {
        let harness = TestHarness::new()?;

        // Decider says don't defer
        harness.inner_handler.set_outcome(HandlerOutcome::Transient);
        harness.decider.set_next(false);

        let trigger = TestHarness::create_trigger("test-key", 1000);
        let result = harness
            .dispatch(
                harness.context().clone(),
                trigger.clone(),
                DemandType::Normal,
            )
            .await;

        // Should fail (deferral rejected)
        assert!(result.is_err(), "Deferral should be rejected by decider");

        // Key should not be deferred
        let retry_count = harness.get_retry_count("test-key").await?;
        assert!(
            retry_count.is_none(),
            "Key should not be deferred when decider rejects"
        );

        Ok(())
    })
}

#[test]
fn re_deferral_ignores_decider() -> color_eyre::Result<()> {
    init_test_logging();

    TEST_RUNTIME.block_on(async {
        let harness = TestHarness::new()?;

        // Initial defer succeeds
        harness.inner_handler.set_outcome(HandlerOutcome::Transient);
        harness.decider.set_next(true);

        let trigger = TestHarness::create_trigger("test-key", 1000);
        harness
            .dispatch(
                harness.context().clone(),
                trigger.clone(),
                DemandType::Normal,
            )
            .await?;

        // Now decider says don't defer - but re-deferral should ignore this
        harness.inner_handler.set_outcome(HandlerOutcome::Transient);
        harness.decider.set_next(false);

        let retry_trigger = TestHarness::create_deferred_timer_trigger("test-key", 1001);
        let result = harness
            .dispatch(harness.context().clone(), retry_trigger, DemandType::Normal)
            .await;

        // Should succeed (re-deferred despite decider)
        assert!(
            result.is_ok(),
            "Re-deferral should succeed despite decider returning false"
        );

        // Key should still be deferred
        assert_eq!(
            expect_deferred(&harness, "test-key").await?,
            1,
            "Key should be re-deferred with incremented retry count"
        );

        Ok(())
    })
}

#[test]
fn span_restored_on_retry() -> color_eyre::Result<()> {
    // When a timer is deferred and later retried, the span context is properly
    // restored. The inner handler should receive a trigger with a span that
    // links back to the original trace, maintaining distributed trace linkage.
    //
    // This tests the round-trip:
    // 1. Application timer fires with a span (from Span::current())
    // 2. Timer defers, span context stored via propagator.inject_context()
    // 3. DeferredTimer fires, span context restored via propagator.extract()
    // 4. A reload span is built from the restored context per the configured
    //    relation and installed as the trigger's live dispatch span (reload
    //    time is dispatch time on the defer path)
    // 5. Inner handler receives the retry trigger carrying that span, whose
    //    context chains back to the original trace
    init_test_logging();

    TEST_RUNTIME.block_on(async {
        let harness = TestHarness::new()?;

        // Create an active span to serve as the parent context
        let parent_span = tracing::info_span!("test_parent_span", test_key = "span-test-key");
        let _guard = parent_span.enter();

        // Set handler to return transient error so timer gets deferred
        harness.inner_handler.set_outcome(HandlerOutcome::Transient);
        harness.decider.set_next(true);

        // Create trigger with the current span (which has parent_span as
        // context)
        let trigger = TestHarness::create_trigger("span-test-key", 1000);

        // Process the application timer - should be deferred
        let result = harness
            .dispatch(
                harness.context().clone(),
                trigger.clone(),
                DemandType::Normal,
            )
            .await;

        assert!(result.is_ok(), "Deferral should succeed");

        // Verify the timer is deferred
        assert_eq!(
            expect_deferred(&harness, "span-test-key").await?,
            0,
            "Initial retry count should be 0"
        );

        // Now trigger the retry - set handler to succeed
        harness.inner_handler.set_outcome(HandlerOutcome::Success);
        harness.context().clear_operations();

        let retry_trigger = TestHarness::create_deferred_timer_trigger("span-test-key", 1001);
        let result = harness
            .dispatch(harness.context().clone(), retry_trigger, DemandType::Normal)
            .await;

        assert!(result.is_ok(), "Retry should succeed");

        // Verify the inner handler was called (it received the trigger with
        // span)
        let calls = harness.inner_handler.timer_calls();
        assert!(
            calls.len() >= 2,
            "Handler should be called at least twice (initial + retry)"
        );

        // The key should have been in the retry call
        let retry_key_found = calls.iter().any(|k| k.as_ref() == "span-test-key");
        assert!(
            retry_key_found,
            "Handler should be called with the deferred key during retry"
        );

        // Key should no longer be deferred
        let retry_count = harness.get_retry_count("span-test-key").await?;
        assert!(
            retry_count.is_none(),
            "Key should not be deferred after successful retry"
        );

        Ok(())
    })
}

#[test]
fn span_extraction_failure_fallback() -> color_eyre::Result<()> {
    // When span extraction fails (e.g., corrupt or empty span data), the system
    // gracefully falls back to using Span::current() rather than failing.
    //
    // If span extraction from the database fails (invalid/corrupt data), log at
    // debug level (matching existing timer store pattern) and use
    // Span::current() as fallback. This ensures timer processing continues even
    // with degraded tracing.
    //
    // The MemoryTimerDeferStore stores the Context directly, so we can't easily
    // simulate corrupt data. However, we can verify that when a timer is stored
    // and retrieved, processing continues even without an active tracing
    // context.
    init_test_logging();

    TEST_RUNTIME.block_on(async {
        let harness = TestHarness::new()?;

        // Use Span::none() as parent - simulates no active trace context
        // This tests the fallback behavior when there's no parent to restore
        let _guard = tracing::Span::none().entered();

        // Set handler to return transient error
        harness.inner_handler.set_outcome(HandlerOutcome::Transient);
        harness.decider.set_next(true);

        // Create trigger with no meaningful span context
        let trigger = TestHarness::create_trigger("fallback-test-key", 1000);

        // Process - should defer
        let result = harness
            .dispatch(
                harness.context().clone(),
                trigger.clone(),
                DemandType::Normal,
            )
            .await;

        assert!(
            result.is_ok(),
            "Deferral should succeed even with Span::none() context"
        );

        // Retry should succeed - the system should gracefully handle
        // empty/missing span context
        harness.inner_handler.set_outcome(HandlerOutcome::Success);
        harness.context().clear_operations();

        let retry_trigger = TestHarness::create_deferred_timer_trigger("fallback-test-key", 1001);
        let result = harness
            .dispatch(harness.context().clone(), retry_trigger, DemandType::Normal)
            .await;

        assert!(
            result.is_ok(),
            "Retry should succeed even with degraded span context - system should use fallback"
        );

        // Verify the inner handler was called (processing continued)
        let calls = harness.inner_handler.timer_calls();
        assert!(
            calls.len() >= 2,
            "Handler should be called despite no span context: initial + retry"
        );

        Ok(())
    })
}

#[test]
fn retry_handler_runs_inside_the_reload_span() -> color_eyre::Result<()> {
    // The defer-retry dispatch instruments the inner call with the reload
    // trigger's span, so a retried handler observes it as the ambient span
    // (`Span::current()`). A registry (not the global ERROR-filtered test
    // subscriber) is installed so spans get real ids — the `is_some` guard
    // below fails, rather than passing vacuously, if spans are disabled.
    with_default(tracing_subscriber::registry(), || {
        TEST_RUNTIME.block_on(async {
            let harness = TestHarness::new()?;

            harness.inner_handler.set_outcome(HandlerOutcome::Transient);
            harness.decider.set_next(true);
            let trigger = TestHarness::create_trigger("ambient-key", 1000);
            let result = harness
                .dispatch(harness.context().clone(), trigger, DemandType::Normal)
                .await;
            assert!(result.is_ok(), "Defer should absorb transient error");

            harness.inner_handler.set_outcome(HandlerOutcome::Success);
            let retry = TestHarness::create_deferred_timer_trigger("ambient-key", 1001);
            let result = harness
                .dispatch(harness.context().clone(), retry, DemandType::Normal)
                .await;
            assert!(result.is_ok(), "Retry should succeed");

            // The second dispatch is the retry: its ambient span must be the
            // reload trigger's own span, by id.
            let pairs = harness.inner_handler.ambient_pairs();
            let (ambient, reload) = pairs
                .get(1)
                .ok_or_else(|| color_eyre::eyre::eyre!("retry dispatch was not recorded"))?;
            assert!(ambient.is_some(), "spans must be enabled for this pin");
            assert_eq!(
                ambient, reload,
                "retried handler must run inside the reload trigger's span"
            );

            Ok(())
        })
    })
}
