//! Shared checks for each deferred queue.

pub mod prop_defer_store;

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
            use Operation::*;
            let store = ($store_constructor).await?;
            let key = $crate::Key::from("sparse");
            let mut queue = Queue::default();
            for op in [
                First(7),
                Set(3),
                Additional(42),
                Additional(19),
                Additional(91),
                Complete(2, true),
                Complete(3, false),
            ] {
                queue.apply(&store, &key, &op).await?;
            }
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
