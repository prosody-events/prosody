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
    DeferModel, DeferOperation, DeferTestInput, TestKeyComponents, apply_operation,
};
use crate::tracing::init_test_logging;
use quickcheck::{QuickCheck, TestResult};
use std::num::NonZeroUsize;
use tokio::runtime::Builder;
use tracing::Instrument;

/// Drives a random operation sequence through the store and the reference
/// model. Compares each result with the model, and asserts I1 and the
/// no-orphan invariant after each operation. See the module docs for the
/// invariant definitions.
#[test]
fn test_defer_store_i1_and_no_orphan_invariants() {
    init_test_logging();
    let _span = tracing::info_span!("test_i1_no_orphan").entered();
    QuickCheck::new().quickcheck(prop_i1_no_orphan as fn(DeferTestInput) -> TestResult);
}

/// A slice read of a legacy key reads only clustering rows, so the key
/// stays unrepaired. The next head read repairs it, and I1 holds again.
#[test]
fn test_legacy_slice_read_holds_invariants() {
    init_test_logging();
    let key_components = vec![TestKeyComponents {
        key: Arc::from("test-key-0"),
    }];
    let operations = vec![
        DeferOperation::SeedLegacy {
            key_index: 0,
            clustering_offsets: vec![5, 10],
            retry_count: Some(2),
        },
        DeferOperation::OffsetsAfter {
            key_index: 0,
            after: 5,
            limit: NonZeroUsize::MIN,
        },
        DeferOperation::GetNext(0),
    ];

    let result = prop_i1_no_orphan(DeferTestInput {
        key_components,
        operations,
    });
    assert!(!result.is_failure(), "{result:?}");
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
            let mut model = DeferModel::new();
            let mut legacy: ahash::HashSet<&Key> = ahash::HashSet::default();
            for (op_idx, op) in input.operations.iter().enumerate() {
                let key = &input.key_components[key_index_of(op)].key;

                // A legacy key has no `next_offset` until an operation reads
                // its head, which repairs the key. The seed writes raw rows,
                // and a slice read gets only clustering rows, so the key
                // stays legacy after each of them.
                if let DeferOperation::SeedLegacy {
                    clustering_offsets,
                    retry_count,
                    ..
                } = op
                {
                    model.apply(op, &input.key_components);
                    store
                        .seed_legacy_for_test(key, clustering_offsets, *retry_count)
                        .await?;
                    legacy.insert(key);
                } else {
                    apply_operation(&store, &mut model, op, op_idx, &input.key_components).await?;
                    if !matches!(op, DeferOperation::OffsetsAfter { .. }) {
                        legacy.remove(key);
                    }
                }

                // I1: the static `next_offset` equals the model minimum. A
                // legacy key has none.
                let db_next = store
                    .read_next_offset_for_invariant_check(key)
                    .await
                    .map_err(|e| color_eyre::eyre::eyre!("op #{op_idx}: {e}"))?;
                let model_min = if legacy.contains(key) {
                    None
                } else {
                    model.get_next(key).map(|(o, _)| o)
                };

                if db_next != model_min {
                    return Err(color_eyre::eyre::eyre!(
                        "I1 after op #{op_idx} key={key}: db={db_next:?} model={model_min:?}"
                    ));
                }

                // no-orphan: if the model says the key has no logical state,
                // the Cassandra partition must also be empty — no clustering
                // rows, no static `next_offset`, no static `retry_count`.
                if model.has_no_state(key) {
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

fn key_index_of(op: &DeferOperation) -> usize {
    match op {
        DeferOperation::GetNext(i)
        | DeferOperation::IsDeferred(i)
        | DeferOperation::DeleteKey(i) => *i,
        DeferOperation::DeferFirst { key_index, .. }
        | DeferOperation::DeferAdditional { key_index, .. }
        | DeferOperation::CompleteThrough { key_index, .. }
        | DeferOperation::OffsetsAfter { key_index, .. }
        | DeferOperation::IncrementRetryCount { key_index, .. }
        | DeferOperation::Append { key_index, .. }
        | DeferOperation::SetRetryCount { key_index, .. }
        | DeferOperation::SeedLegacy { key_index, .. } => *key_index,
    }
}
