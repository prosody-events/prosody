//! Property-based tests for timer defer store operations.
//!
//! Tests the `TimerDeferStore` trait using a simple reference model to verify
//! correctness across both memory and Cassandra implementations.

pub(crate) use apply::apply_operation;
pub(crate) use successor::Reload;
use verify::verify_head;

mod apply;
mod input;
mod model;
mod successor;
mod verify;

pub use input::{TestKeyComponents, TimerDeferOperation, TimerDeferTestInput};
pub use model::TimerDeferModel;

/// Compare each queue with the reference model. Exercise the durable
/// successor transitions with the same inputs on both stores.
pub(crate) async fn prop_timer_defer_store_model_equivalence<S: Reload>(
    store: &S,
    input: TimerDeferTestInput,
) -> color_eyre::Result<()> {
    // Clean up keys from this trial to ensure isolation
    for key_comp in &input.key_components {
        store
            .delete_key(&key_comp.key)
            .await
            .map_err(|e| color_eyre::eyre::eyre!("Failed to clean up key: {e:?}"))?;
    }

    input
        .successor
        .check(store, &input.key_components[0].key)
        .await?;

    let mut model = TimerDeferModel::default();

    // Apply all operations to both store and model, verifying queries inline
    for (op_idx, op) in input.operations.iter().enumerate() {
        apply_operation(store, &mut model, op, op_idx, &input.key_components).await?;
    }

    // Verify final state matches
    for component in &input.key_components {
        verify_head(store, &model, &component.key).await?;
    }

    Ok(())
}

// ============================================================================
// MemoryTimerDeferStore tests
// ============================================================================

#[cfg(test)]
mod memory_store_tests {
    use crate::consumer::middleware::defer::timer::store::memory::MemoryTimerDeferStore;
    use crate::otel::SpanRelation;
    use std::convert::Infallible;

    crate::timer_defer_store_tests!(async {
        Ok::<_, Infallible>(MemoryTimerDeferStore::new(SpanRelation::default()))
    });
}
