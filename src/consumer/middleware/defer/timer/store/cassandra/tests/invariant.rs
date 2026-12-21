//! Property tests asserting the two `next_timer` storage invariants after
//! every operation against a live Cassandra cluster, with a reference model
//! as the oracle:
//!
//! - **I1** — `next_timer.time` equals the minimum live timer for the key
//!   (`next_timer` strictly encodes the minimum live row).
//! - **I4 (no-orphan)** — `next_timer` is present iff live rows are present.
//!   When the model says a key has no logical state, the Cassandra partition
//!   must be empty: no clustering rows, no static `next_timer`, no static
//!   `retry_count`.

use super::*;
use crate::consumer::middleware::defer::timer::store::tests::prop_timer_defer_store::{
    TimerDeferModel, TimerDeferOperation, TimerDeferTestInput, apply_operation,
};
use crate::tracing::init_test_logging;
use quickcheck::{QuickCheck, TestResult};
use tokio::runtime::Builder;
use tracing::Instrument;

/// Drives a random operation sequence through the store and the reference
/// model, asserting I1 and I4 after each operation. See the module docs for
/// the invariant definitions.
#[test]
fn test_timer_defer_store_i1_i4_invariant() {
    init_test_logging();
    let _span = tracing::info_span!("test_i1_i4").entered();
    QuickCheck::new()
        .tests(integration_test_count(25))
        .quickcheck(prop_i1_i4 as fn(TimerDeferTestInput) -> TestResult);
}

fn prop_i1_i4(input: TimerDeferTestInput) -> TestResult {
    let span = tracing::Span::current();
    let runtime = match Builder::new_multi_thread().enable_all().build() {
        Ok(rt) => rt,
        Err(e) => return TestResult::error(format!("Runtime: {e}")),
    };
    let store = match runtime.block_on(build_test_store().instrument(span.clone())) {
        Ok(s) => s,
        Err(e) => return TestResult::error(format!("Store: {e}")),
    };
    let input_dbg = format!("{input:#?}");
    match runtime.block_on(
        async move {
            let mut model = TimerDeferModel::default();
            for (op_idx, op) in input.operations.iter().enumerate() {
                let key_index = op.key_index();
                let key = input.key_components[key_index].key.clone();

                if let TimerDeferOperation::SeedLegacy {
                    clustering_times,
                    retry_count,
                    ..
                } = op
                {
                    model.apply(op, &input.key_components);
                    store
                        .seed_legacy_for_test(&key, clustering_times, *retry_count)
                        .await?;
                    // The next operation repairs this key's missing hint.
                    continue;
                }
                apply_operation(&store, &mut model, op, op_idx, &input.key_components).await?;

                // I1: the static `next_timer.time` equals the model minimum.
                let db_next = store
                    .read_next_timer_for_invariant_check(&key)
                    .await
                    .map_err(|e| color_eyre::eyre::eyre!("op #{op_idx}: {e}"))?;
                let model_min = model.get_next(&key).map(|(time, ..)| time);

                let db_time = db_next.as_ref().map(|(t, _)| *t);
                if db_time != model_min {
                    return Err(color_eyre::eyre::eyre!(
                        "I1 after op #{op_idx} key={key}: db={db_time:?} model={model_min:?}"
                    ));
                }

                // I4 (no-orphan): if the model says the key has no logical
                // state, the Cassandra partition must also be empty — no
                // clustering rows, no static `next_timer`, no static
                // `retry_count`.
                if model.has_no_state(&key) {
                    let (has_clustering, next_set, rc_set) = store
                        .read_partition_liveness_for_invariant_check(&key)
                        .await
                        .map_err(|e| color_eyre::eyre::eyre!("op #{op_idx}: {e}"))?;
                    if has_clustering || next_set || rc_set {
                        return Err(color_eyre::eyre::eyre!(
                            "I4 (no-orphan) after op #{op_idx} key={key}: model empty but DB has \
                             clustering={has_clustering} next_timer={next_set} \
                             retry_count={rc_set}"
                        ));
                    }
                }
            }
            Ok::<_, color_eyre::Report>(())
        }
        .instrument(span),
    ) {
        Ok(()) => TestResult::passed(),
        Err(e) => TestResult::error(format!("{e}\nFailing input:\n{input_dbg}")),
    }
}
