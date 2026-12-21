//! The checks that compare the store with the reference model.

use super::{TimerDeferModel, TimerDeferTestInput};
use crate::Key;
use crate::consumer::middleware::defer::timer::store::{
    TimerDeferStore, TimerRetryCompletionResult,
};
use crate::timers::Trigger;
use std::error::Error;

/// Checks that the store returned the tag that the model holds for the next
/// timer of `key`. A legacy row has no tag, so it takes any tag.
pub(super) fn verify_tag(
    model: &TimerDeferModel,
    key: &Key,
    next: Option<&Trigger>,
    op: &str,
) -> color_eyre::Result<()> {
    match (model.next_tag(key), next) {
        (Some(expected), Some(trigger)) if trigger.tag != expected => Err(color_eyre::eyre::eyre!(
            "{op} tag mismatch for key={key}: expected {expected}, got {}",
            trigger.tag
        )),
        _ => Ok(()),
    }
}

/// Verifies that model and store are equivalent for all key components.
pub(super) async fn verify_final_state<S>(
    store: &S,
    model: &TimerDeferModel,
    input: &TimerDeferTestInput,
) -> color_eyre::Result<()>
where
    S: TimerDeferStore,
    S::Error: Error + Send + Sync + 'static,
{
    // Check ALL keys used in operations
    for key_comp in &input.key_components {
        let key = &key_comp.key;

        let model_result = model.get_next(key);
        let next = store
            .get_next_deferred_timer(key)
            .await
            .map_err(|e| color_eyre::eyre::eyre!("Get next failed: {e:?}"))?;
        verify_tag(
            model,
            key,
            next.as_ref().map(|(trigger, _)| trigger),
            "Final",
        )?;
        let store_result = next.map(|(trigger, retry_count)| (trigger.time, retry_count));

        match (model_result, store_result) {
            (Some((exp_time, exp_retry)), Some((act_time, act_retry))) => {
                if exp_time != act_time {
                    return Err(color_eyre::eyre::eyre!(
                        "Time mismatch for key={key}: expected {exp_time}, got {act_time}"
                    ));
                }
                if exp_retry != act_retry {
                    return Err(color_eyre::eyre::eyre!(
                        "Retry count mismatch for key={key}: expected {exp_retry}, got {act_retry}"
                    ));
                }
            }
            (None, None) => {
                // Both agree key has no timers - correct
            }
            (Some((exp_time, exp_retry)), None) => {
                return Err(color_eyre::eyre::eyre!(
                    "Key={key} exists in model (time={exp_time}, retry={exp_retry}) but not in \
                     store"
                ));
            }
            (None, Some((act_time, act_retry))) => {
                return Err(color_eyre::eyre::eyre!(
                    "Key={key} exists in store (time={act_time}, retry={act_retry}) but not in \
                     model"
                ));
            }
        }
    }

    Ok(())
}

/// Verifies `complete_retry_success` against the model. The result reports
/// whether the queue keeps work, and the store reports the successor itself.
pub(super) async fn verify_completion_result<S>(
    store: &S,
    model: &TimerDeferModel,
    result: TimerRetryCompletionResult,
    key: &Key,
    op_idx: usize,
) -> color_eyre::Result<()>
where
    S: TimerDeferStore,
    S::Error: Error + Send + Sync + 'static,
{
    let expected_next = model.get_next(key);
    let expected = if expected_next.is_some() {
        TimerRetryCompletionResult::MoreTimers
    } else {
        TimerRetryCompletionResult::Completed
    };
    if expected != result {
        return Err(color_eyre::eyre::eyre!(
            "Op #{op_idx} CompleteRetrySuccess mismatch for key={key}: expected {expected:?}, got \
             {result:?}"
        ));
    }

    let next = store.get_next_deferred_timer(key).await.map_err(|e| {
        color_eyre::eyre::eyre!("Op #{op_idx} CompleteRetrySuccess successor read failed: {e:?}")
    })?;
    let op = format!("Op #{op_idx} CompleteRetrySuccess");
    verify_tag(model, key, next.as_ref().map(|(trigger, _)| trigger), &op)?;
    let actual_next = next.map(|(trigger, _)| trigger.time);
    if expected_next.map(|(time, _)| time) != actual_next {
        return Err(color_eyre::eyre::eyre!(
            "Op #{op_idx} CompleteRetrySuccess successor mismatch for key={key}: expected \
             {expected_next:?}, got {actual_next:?}"
        ));
    }
    Ok(())
}
