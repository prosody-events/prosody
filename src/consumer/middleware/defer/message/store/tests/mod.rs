//! Tests for the `MessageDeferStore` trait implementations.
//!
//! This module contains property-based tests that verify the behavior
//! of any implementation of the `MessageDeferStore` trait using model-based
//! testing.

pub mod prop_defer_store;

/// Alias for the result returned by defer store tests.
pub type TestStoreResult = Result<(), String>;

/// Generate comprehensive test suite for a `MessageDeferStore` implementation.
///
/// This macro creates property-based tests using `QuickCheck` to verify
/// that a `MessageDeferStore` implementation correctly handles all operations
/// by comparing against a simple reference model.
///
/// # Usage
///
/// ```rust,ignore
/// defer_store_tests!(async { MyStore::new().await });
/// ```
#[macro_export]
macro_rules! defer_store_tests {
    ($store_constructor:expr) => {
        use quickcheck::{QuickCheck, TestResult};
        use tokio::runtime::Builder;
        use tracing::Instrument;
        use $crate::consumer::middleware::defer::message::store::tests::prop_defer_store::*;

        #[tokio::test]
        async fn deferred_prefix_preserves_the_suffix() -> color_eyre::Result<()> {
            use $crate::consumer::middleware::defer::message::store::MessageDeferStore;
            let store = ($store_constructor).await?;
            let key = $crate::Key::from("sparse");
            store.defer_first_message(&key, 7).await?;
            store.set_retry_count(&key, 3).await?;
            for offset in [42, 19, 91] {
                store.defer_additional_message(&key, offset).await?;
            }
            assert_eq!(store.offsets_after(&key, 7, 2).await?.as_slice(), [19, 42]);
            store.complete_through(&key, 7, 42, Some(91)).await?;
            assert_eq!(store.get_next_deferred_message(&key).await?, Some((91, 1)));
            assert_eq!(store.offsets_after(&key, 0, 4).await?.as_slice(), [91]);
            store.complete_through(&key, 91, 91, None).await?;
            assert_eq!(store.get_next_deferred_message(&key).await?, None);
            Ok(())
        }

        #[test]
        fn test_defer_store_model_equivalence() {
            // Initialize test logging
            $crate::tracing::init_test_logging();
            let _span = tracing::info_span!("test").entered();

            QuickCheck::new()
                .quickcheck(prop_model_equivalence as fn(DeferTestInput) -> TestResult);
        }

        fn prop_model_equivalence(input: DeferTestInput) -> TestResult {
            // Capture the current span to propagate into async runtime
            let span = tracing::Span::current();

            // Create runtime for this test invocation
            let runtime = match Builder::new_multi_thread().enable_all().build() {
                Ok(rt) => rt,
                Err(e) => return TestResult::error(format!("Failed to create runtime: {e}")),
            };

            // Create store instance - evaluates the constructor expression
            let store = match runtime.block_on(($store_constructor).instrument(span.clone())) {
                Ok(s) => s,
                Err(e) => return TestResult::error(format!("Failed to create store: {e:?}")),
            };

            let input_dbg = format!("{input:#?}");
            // Call the async test function within the same runtime
            match runtime.block_on(
                async { prop_defer_store_model_equivalence(&store, input).await }.instrument(span),
            ) {
                Ok(()) => TestResult::passed(),
                Err(e) => TestResult::error(format!("{e:?}\nFailing input:\n{input_dbg}")),
            }
        }
    };
}
