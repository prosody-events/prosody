//! Error propagation and classification of timer operations.

use super::super::store::StoreOp;
use super::*;
use crate::consumer::middleware::defer::timer::context::TimerDeferContextError;
use crate::consumer::middleware::tests::test_support::faults::{FailableStoreError, FaultKind};
use crate::error::{ClassifyError, ErrorCategory};
use std::convert::Infallible;

#[tokio::test]
async fn scheduled_propagates_immediate_store_error() -> color_eyre::Result<()> {
    let harness = ContextTestHarness::new("test-key");
    harness.defer_timer(1000).await?;
    let store = FailableTimerStore::new(harness.store.clone(), TimerCapture::default());
    store
        .next_fault
        .set(Some((StoreOp::DeferredTimes, FaultKind::Transient)));
    let key = harness.key().clone();
    let context = TimerDeferContext::new(harness.inner_context, store, key);

    let result = context.scheduled(TimerType::Application).await;
    assert!(matches!(
        result,
        Err(TimerDeferContextError::Store(FailableStoreError::Transient))
    ));
    Ok(())
}

#[tokio::test]
async fn scheduled_returns_all_items_on_success() -> color_eyre::Result<()> {
    let harness = ContextTestHarness::new("test-key");
    harness.defer_timer(1000).await?;
    for time in [4000, 2000, 3000] {
        harness.defer_additional_timer(time).await?;
    }

    let context = harness.create_wrapped_context();
    let times = context.scheduled(TimerType::Application).await?;
    assert_eq!(
        times,
        [1000_u32, 2000, 3000, 4000].map(CompactDateTime::from)
    );
    Ok(())
}

/// `TimerDeferContextError` classifies errors correctly by delegation.
#[test]
fn context_error_classification_delegates_correctly() {
    init_test_logging();

    // Create errors with known classifications
    let transient_error = OutcomeError::Transient;
    let permanent_error = OutcomeError::Permanent;

    // Context errors should delegate to inner error classification
    let context_transient: TimerDeferContextError<OutcomeError, Infallible> =
        TimerDeferContextError::Context(transient_error);
    assert!(
        matches!(context_transient.classify_error(), ErrorCategory::Transient),
        "Context(Transient) should classify as Transient"
    );

    let context_permanent: TimerDeferContextError<OutcomeError, Infallible> =
        TimerDeferContextError::Context(permanent_error);
    assert!(
        matches!(context_permanent.classify_error(), ErrorCategory::Permanent),
        "Context(Permanent) should classify as Permanent"
    );

    // Store errors should delegate to inner error classification
    let store_transient: TimerDeferContextError<Infallible, OutcomeError> =
        TimerDeferContextError::Store(OutcomeError::Transient);
    assert!(
        matches!(store_transient.classify_error(), ErrorCategory::Transient),
        "Store(Transient) should classify as Transient"
    );

    let store_permanent: TimerDeferContextError<Infallible, OutcomeError> =
        TimerDeferContextError::Store(OutcomeError::Permanent);
    assert!(
        matches!(store_permanent.classify_error(), ErrorCategory::Permanent),
        "Store(Permanent) should classify as Permanent"
    );
}
