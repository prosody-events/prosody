//! Property tests asserting the two `next_offset` storage invariants after
//! every operation against a live Cassandra cluster, with a reference model
//! as the oracle:
//!
//! - **I1** — `next_offset` equals the minimum live offset for the key
//!   (`next_offset` strictly encodes the minimum live row).
//! - **no-orphan** — `next_offset` is present iff live rows are present. When
//!   the model says a key has no logical state, the Cassandra partition must be
//!   empty: no clustering rows, no static `next_offset`, no static
//!   `retry_count`.

use super::*;
use crate::consumer::middleware::defer::message::store::tests::prop_defer_store::{
    DeferTestInput, Operation, Queue,
};
use crate::tracing::init_test_logging;
use quickcheck::{QuickCheck, TestResult};
use std::collections::BTreeMap;
use tokio::runtime::Builder;
use tracing::Instrument;

/// Drives a random operation sequence through the store and the reference
/// model, asserting I1 and the no-orphan invariant after each operation. See
/// the module docs for the invariant definitions.
#[test]
fn test_defer_store_i1_and_no_orphan_invariants() {
    init_test_logging();
    let _span = tracing::info_span!("test_i1_no_orphan").entered();
    QuickCheck::new().quickcheck(prop_i1_no_orphan as fn(DeferTestInput) -> TestResult);
}

fn prop_i1_no_orphan(input: DeferTestInput) -> TestResult {
    let span = tracing::Span::current();
    let runtime = match Builder::new_multi_thread().enable_all().build() {
        Ok(rt) => rt,
        Err(e) => return TestResult::error(format!("Runtime: {e}")),
    };
    let store = match runtime.block_on(build_store().instrument(span.clone())) {
        Ok(s) => s,
        Err(e) => return TestResult::error(format!("Store: {e}")),
    };
    let input_dbg = format!("{input:#?}");
    match runtime.block_on(
        async move {
            let mut queues = BTreeMap::<Key, Queue>::new();
            for (op_idx, (key, op)) in input.0.iter().enumerate() {
                let queue = queues.entry(key.clone()).or_default();
                if let Operation::Legacy(offsets, count) = op {
                    store
                        .seed_legacy_for_test(key, offsets, Some(*count))
                        .await?;
                    queue.seed(offsets, *count);
                    // The first read repairs the missing static column.
                    continue;
                }
                queue.apply(&store, key, op).await?;
                // I1: the static `next_offset` equals the model minimum.
                let db_next = store
                    .read_next_offset_for_invariant_check(key)
                    .await
                    .map_err(|e| color_eyre::eyre::eyre!("op #{op_idx}: {e}"))?;
                let model_min = queue.head().map(|(o, _)| o);

                if db_next != model_min {
                    return Err(color_eyre::eyre::eyre!(
                        "I1 after op #{op_idx} key={key}: db={db_next:?} model={model_min:?}"
                    ));
                }

                // no-orphan: if the model says the key has no logical state,
                // the Cassandra partition must also be empty — no clustering
                // rows, no static `next_offset`, no static `retry_count`.
                if model_min.is_none() {
                    let (has_clustering, next_set, rc_set) = store
                        .read_partition_liveness_for_invariant_check(key)
                        .await
                        .map_err(|e| color_eyre::eyre::eyre!("op #{op_idx}: {e}"))?;
                    if has_clustering || next_set || rc_set {
                        return Err(color_eyre::eyre::eyre!(
                            "no-orphan after op #{op_idx} key={key}: model empty but DB has \
                             clustering={has_clustering} next_offset={next_set} \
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
