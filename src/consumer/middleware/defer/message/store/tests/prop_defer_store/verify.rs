//! The checks that compare the store with the reference model.

use super::{DeferModel, DeferTestInput};
use crate::consumer::middleware::defer::message::store::{
    MessageDeferStore, MessageRetryCompletionResult,
};
use crate::{Key, Offset};
use std::error::Error;

/// Verifies that model and store are equivalent for all key components.
pub(super) async fn verify_final_state<S>(
    store: &S,
    model: &DeferModel,
    input: &DeferTestInput,
) -> color_eyre::Result<()>
where
    S: MessageDeferStore,
    S::Error: Error + Send + Sync + 'static,
{
    // Check ALL keys used in operations
    for key_comp in &input.key_components {
        let key = &key_comp.key;

        let model_result = model.get_next(key);
        let store_result = store
            .get_next_deferred_message(key)
            .await
            .map_err(|e| color_eyre::eyre::eyre!("Get next failed: {e:?}"))?;

        match (model_result, store_result) {
            (Some((exp_offset, exp_retry)), Some((act_offset, act_retry))) => {
                if exp_offset != act_offset {
                    return Err(color_eyre::eyre::eyre!(
                        "Offset mismatch for key={key}: expected {exp_offset}, got {act_offset}"
                    ));
                }
                if exp_retry != act_retry {
                    return Err(color_eyre::eyre::eyre!(
                        "Retry count mismatch for key={key}: expected {exp_retry}, got {act_retry}"
                    ));
                }
            }
            (None, None) => {
                // Both agree key has no messages - correct
            }
            (Some((exp_offset, exp_retry)), None) => {
                return Err(color_eyre::eyre::eyre!(
                    "Key={key} exists in model (offset={exp_offset}, retry={exp_retry}) but not \
                     in store"
                ));
            }
            (None, Some((act_offset, act_retry))) => {
                return Err(color_eyre::eyre::eyre!(
                    "Key={key} exists in store (offset={act_offset}, retry={act_retry}) but not \
                     in model"
                ));
            }
        }
    }

    Ok(())
}

/// Verifies `complete_through` against the model. The result reports
/// whether the queue keeps work, and the store reports the successor and its
/// retry count.
pub(super) async fn verify_completion_result<S>(
    store: &S,
    expected_next: Option<(Offset, u32)>,
    result: MessageRetryCompletionResult,
    key: &Key,
    op_idx: usize,
) -> color_eyre::Result<()>
where
    S: MessageDeferStore,
    S::Error: Error + Send + Sync + 'static,
{
    let expected = if expected_next.is_some() {
        MessageRetryCompletionResult::MoreMessages
    } else {
        MessageRetryCompletionResult::Completed
    };
    if expected != result {
        return Err(color_eyre::eyre::eyre!(
            "Op #{op_idx} CompleteThrough mismatch for key={key}: expected {expected:?}, got \
             {result:?}"
        ));
    }

    let actual_next = store.get_next_deferred_message(key).await.map_err(|e| {
        color_eyre::eyre::eyre!("Op #{op_idx} CompleteThrough successor read failed: {e:?}")
    })?;
    if expected_next != actual_next {
        return Err(color_eyre::eyre::eyre!(
            "Op #{op_idx} CompleteThrough successor mismatch for key={key}: expected \
             {expected_next:?}, got {actual_next:?}"
        ));
    }
    Ok(())
}
