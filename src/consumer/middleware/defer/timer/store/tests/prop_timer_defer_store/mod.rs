//! Property-based tests for timer defer store operations.
//!
//! Tests the `TimerDeferStore` trait using a simple reference model to verify
//! correctness across both memory and Cassandra implementations.

use crate::consumer::middleware::defer::timer::store::TimerDeferStore;
use crate::otel::SpanRelation;
use apply::apply_operation;
use std::error::Error;
use verify::verify_final_state;

mod apply;
mod input;
mod model;
mod verify;

pub use input::{TestKeyComponents, TimerDeferOperation, TimerDeferTestInput};
pub use model::TimerDeferModel;

/// Verifies that timer defer store operations match the reference model
/// behavior.
///
/// # Test Strategy
///
/// 1. Start with empty store and model
/// 2. Apply sequence of random operations to both
/// 3. Verify that for every key:
///    - `store.get_next(&key)` matches `model.get_next(&key)`
///    - Both time and `retry_count` are identical
///
/// # Errors
///
/// Returns an error if:
/// - Store operations fail
/// - Store state doesn't match model state
pub async fn prop_timer_defer_store_model_equivalence<S>(
    store: &S,
    input: TimerDeferTestInput,
) -> color_eyre::Result<()>
where
    S: TimerDeferStore,
    S::Error: Error + Send + Sync + 'static,
{
    // Clean up keys from this trial to ensure isolation
    for key_comp in &input.key_components {
        store
            .delete_key(&key_comp.key)
            .await
            .map_err(|e| color_eyre::eyre::eyre!("Failed to clean up key: {e:?}"))?;
    }

    let mut model = TimerDeferModel::new();

    // Apply all operations to both store and model, verifying queries inline
    for (op_idx, op) in input.operations.iter().enumerate() {
        apply_operation(store, &mut model, op, op_idx, &input.key_components).await?;
    }

    // Verify final state matches
    verify_final_state(store, &model, &input).await?;

    Ok(())
}

// ============================================================================
// MemoryTimerDeferStore tests
// ============================================================================

#[cfg(test)]
mod memory_store_tests {
    use crate::consumer::middleware::defer::timer::store::memory::MemoryTimerDeferStore;
    use std::convert::Infallible;

    crate::timer_defer_store_tests!(async {
        Ok::<_, Infallible>(MemoryTimerDeferStore::new(SpanRelation::default()))
    });
}
