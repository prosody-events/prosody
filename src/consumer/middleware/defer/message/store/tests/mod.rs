//! Shared checks for each deferred queue.

pub mod prop_defer_store;

/// Alias for the result returned by defer store tests.
pub type TestStoreResult = Result<(), String>;

/// Run the same queue and model checks on each backend.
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
            for _ in 0..2_u8 {
                store.complete_through(&key, 42, Some(91)).await?;
            }
            assert_eq!(store.get_next_deferred_message(&key).await?, Some((91, 1)));
            assert_eq!(store.offsets_after(&key, 0, 4).await?.as_slice(), [91]);
            store.complete_through(&key, 91, None).await?;
            assert_eq!(store.get_next_deferred_message(&key).await?, None);
            Ok(())
        }

        #[test]
        fn test_defer_store_model_equivalence() {
            $crate::tracing::init_test_logging();
            let _span = tracing::info_span!("test").entered();

            QuickCheck::new()
                .quickcheck(prop_model_equivalence as fn(DeferTestInput) -> TestResult);
        }

        fn prop_model_equivalence(input: DeferTestInput) -> TestResult {
            let span = tracing::Span::current();

            let runtime = match Builder::new_multi_thread().enable_all().build() {
                Ok(rt) => rt,
                Err(e) => return TestResult::error(format!("Failed to create runtime: {e}")),
            };

            let store = match runtime.block_on(($store_constructor).instrument(span.clone())) {
                Ok(s) => s,
                Err(e) => return TestResult::error(format!("Failed to create store: {e:?}")),
            };

            let input_dbg = format!("{input:#?}");
            match runtime.block_on(
                async { prop_defer_store_model_equivalence(&store, input).await }.instrument(span),
            ) {
                Ok(()) => TestResult::passed(),
                Err(e) => TestResult::error(format!("{e:?}\nFailing input:\n{input_dbg}")),
            }
        }
    };
}
