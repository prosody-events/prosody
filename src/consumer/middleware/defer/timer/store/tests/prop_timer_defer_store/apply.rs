//! Apply each operation to the store and the reference model.

use super::verify::verify_head;
use super::{TestKeyComponents, TimerDeferModel, TimerDeferOperation};
use crate::Key;
use crate::consumer::middleware::defer::timer::store::{
    TimerDeferStore, TimerRetryCompletionResult,
};
use crate::timers::datetime::CompactDateTime;
use crate::timers::{TimerType, Trigger};
use color_eyre::eyre::{WrapErr, ensure};
use tracing::Span;

/// Creates a test trigger with the given key, time, and tag.
pub(super) fn create_test_trigger(key: &Key, time: CompactDateTime, tag: i32) -> Trigger {
    Trigger::with_tag(
        key.clone(),
        time,
        TimerType::Application,
        tag,
        Span::current(),
    )
}

/// A completion must use the tag that the model held before the operation.
pub(crate) async fn apply_operation<S: TimerDeferStore>(
    store: &S,
    model: &mut TimerDeferModel,
    op: &TimerDeferOperation,
    index: usize,
    keys: &[TestKeyComponents],
) -> color_eyre::Result<()> {
    let key = &keys[op.key_index()].key;
    let result = async {
        match op {
            TimerDeferOperation::GetNext(_) => verify_head(store, model, key).await?,
            TimerDeferOperation::IsDeferred(_) => {
                let count = store.is_deferred(key).await?;
                let expected = model.get_next(key).map(|(_, _, count)| count);
                ensure!(
                    count == expected,
                    "the retry count was {count:?}, expected {expected:?}"
                );
            }
            TimerDeferOperation::DeferFirst { time, tag, .. } => {
                store
                    .defer_first_timer(&create_test_trigger(key, *time, *tag))
                    .await?;
            }
            TimerDeferOperation::DeferAdditional { time, tag, .. } => {
                store
                    .defer_additional_timer(&create_test_trigger(key, *time, *tag))
                    .await?;
            }
            TimerDeferOperation::CompleteRetrySuccess { time, .. } => {
                let tag = model.tag(key, *time).unwrap_or_default();
                let result = store.complete_retry_success(key, *time, tag).await?;
                model.apply(op, keys);
                let expected = model.get_next(key);
                ensure!(
                    (result == TimerRetryCompletionResult::MoreTimers) == expected.is_some(),
                    "the completion returned {result:?}, expected a head of {expected:?}"
                );
                return verify_head(store, model, key).await;
            }
            TimerDeferOperation::IncrementRetryCount {
                current_retry_count,
                ..
            } => {
                let count = store
                    .increment_retry_count(key, *current_retry_count)
                    .await?;
                ensure!(
                    count == current_retry_count.saturating_add(1),
                    "the retry count rose from {current_retry_count} to {count}"
                );
            }
            TimerDeferOperation::Append { time, tag, .. } => {
                store
                    .append_deferred_timer(&create_test_trigger(key, *time, *tag))
                    .await?;
            }
            TimerDeferOperation::Remove { time, .. } => {
                store.remove_deferred_timer(key, *time).await?;
            }
            TimerDeferOperation::SetRetryCount { retry_count, .. } => {
                store.set_retry_count(key, *retry_count).await?;
            }
            TimerDeferOperation::DeleteKey(_) => store.delete_key(key).await?,
            TimerDeferOperation::SeedLegacy {
                clustering_times,
                retry_count,
                ..
            } => {
                for &time in clustering_times {
                    store
                        .append_deferred_timer(&create_test_trigger(key, time, 0))
                        .await?;
                }
                if let Some(count) = retry_count {
                    store.set_retry_count(key, *count).await?;
                }
            }
        }
        model.apply(op, keys);
        Ok(())
    }
    .await;
    result.wrap_err_with(|| format!("operation {index} on key {key} failed with {op:?}"))
}
