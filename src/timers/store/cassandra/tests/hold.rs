//! A held timer change against the same calls written at once, on a
//! Cassandra store. The memory instance in `timers::change::tests` documents
//! the property.

use super::super::cassandra_store;
use crate::consumer::partition::ShutdownPhase;
use crate::telemetry::Telemetry;
use crate::test_util::{TEST_RUNTIME, integration_test_count, test_cassandra_config};
use crate::timers::change::tests::{Attempts, held_matches_immediate};
use crate::timers::test_support::{own_past_slabs, setup_timer_manager_with_store, test_segment};
use quickcheck::{QuickCheck, TestResult};

/// The held change of each attempt equals the calls written at once.
#[test]
fn prop_held_timers_match_immediate_calls() {
    fn prop(attempts: Attempts) -> TestResult {
        let result = TEST_RUNTIME.block_on(async {
            let telemetry = Telemetry::new();
            let store = cassandra_store(&test_cassandra_config(), test_segment("", 60_u32)).await?;
            let past = own_past_slabs(&store).await?;
            let (stream, manager, shutdown) =
                setup_timer_manager_with_store(store.clone(), ShutdownPhase::default(), &telemetry)
                    .await?;
            let (shutdown, events) = (shutdown.subscribe(), telemetry.subscribe());
            let run =
                held_matches_immediate(&manager, &store, stream, past, shutdown, events, attempts);
            Box::pin(run).await
        });
        match result {
            Ok(()) => TestResult::passed(),
            Err(error) => TestResult::error(format!("{error:?}")),
        }
    }

    QuickCheck::new()
        .tests(integration_test_count(25))
        .quickcheck(prop as fn(Attempts) -> TestResult);
}
