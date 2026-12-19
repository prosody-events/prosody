//! The application of each operation to the store and to the reference
//! model.

use super::verify::{verify_completion_result, verify_tag};
use super::{TestKeyComponents, TimerDeferModel, TimerDeferOperation};
use crate::Key;
use crate::consumer::middleware::defer::timer::store::TimerDeferStore;
use crate::timers::datetime::CompactDateTime;
use crate::timers::{TimerType, Trigger};
use color_eyre::eyre::Report;
use std::error::Error;
use tracing::Span;

/// Creates a test trigger with the given key, time, and tag.
fn create_test_trigger(key: &Key, time: CompactDateTime, tag: i32) -> Trigger {
    Trigger::with_tag(
        key.clone(),
        time,
        TimerType::Application,
        tag,
        Span::current(),
    )
}

/// Handles query operations (`GetNext`, `IsDeferred`) by verifying against
/// model.
async fn apply_query_operation<S>(
    store: &S,
    model: &TimerDeferModel,
    op: &TimerDeferOperation,
    op_idx: usize,
    key_components: &[TestKeyComponents],
) -> color_eyre::Result<()>
where
    S: TimerDeferStore,
    S::Error: Error + Send + Sync + 'static,
{
    match op {
        TimerDeferOperation::GetNext(key_index) => {
            let key = &key_components[*key_index].key;

            let expected = model.get_next(key);
            let next = store
                .get_next_deferred_timer(key)
                .await
                .map_err(|e| color_eyre::eyre::eyre!("Op #{op_idx} GetNext failed: {e:?}"))?;
            let op = format!("Op #{op_idx} GetNext");
            verify_tag(model, key, next.as_ref().map(|(trigger, _)| trigger), &op)?;
            let actual = next.map(|(trigger, retry_count)| (trigger.time, retry_count));

            if expected != actual {
                return Err(color_eyre::eyre::eyre!(
                    "Op #{op_idx} GetNext mismatch for key={key}: expected {expected:?}, got \
                     {actual:?}"
                ));
            }
            Ok(())
        }
        TimerDeferOperation::IsDeferred(key_index) => {
            let key = &key_components[*key_index].key;

            let expected = model.is_deferred(key);
            let actual = store
                .is_deferred(key)
                .await
                .map_err(|e| color_eyre::eyre::eyre!("Op #{op_idx} IsDeferred failed: {e:?}"))?;

            if expected != actual {
                return Err(color_eyre::eyre::eyre!(
                    "Op #{op_idx} IsDeferred mismatch for key={key}: expected {expected:?}, got \
                     {actual:?}"
                ));
            }
            Ok(())
        }
        _ => Err(color_eyre::eyre::eyre!(
            "Internal error: query operation expected"
        )),
    }
}

/// Applies `complete_retry_success` with result verification.
async fn apply_complete_retry<S>(
    store: &S,
    model: &mut TimerDeferModel,
    key_index: usize,
    time: CompactDateTime,
    op_idx: usize,
    op: &TimerDeferOperation,
    key_components: &[TestKeyComponents],
) -> color_eyre::Result<()>
where
    S: TimerDeferStore,
    S::Error: Error + Send + Sync + 'static,
{
    let key = &key_components[key_index].key;

    model.apply(op, key_components);

    let result = store
        .complete_retry_success(key, time)
        .await
        .map_err(|e| color_eyre::eyre::eyre!("Op #{op_idx} CompleteRetrySuccess failed: {e:?}"))?;

    verify_completion_result(store, model, result, key, op_idx).await
}

/// Applies `increment_retry_count` with return value verification.
async fn apply_increment_retry<S>(
    store: &S,
    model: &mut TimerDeferModel,
    key_index: usize,
    current_retry_count: u32,
    op_idx: usize,
    op: &TimerDeferOperation,
    key_components: &[TestKeyComponents],
) -> color_eyre::Result<()>
where
    S: TimerDeferStore,
    S::Error: Error + Send + Sync + 'static,
{
    let key = &key_components[key_index].key;

    model.apply(op, key_components);
    let new_count = store
        .increment_retry_count(key, current_retry_count)
        .await
        .map_err(|e| color_eyre::eyre::eyre!("Op #{op_idx} IncrementRetryCount failed: {e:?}"))?;

    let expected_count = current_retry_count.saturating_add(1);
    if new_count != expected_count {
        return Err(color_eyre::eyre::eyre!(
            "Op #{op_idx} IncrementRetryCount returned {new_count}, expected {expected_count}"
        ));
    }
    Ok(())
}

/// Context for mutation operation execution.
struct MutationContext<'a, S> {
    store: &'a S,
    op_idx: usize,
    key_components: &'a [TestKeyComponents],
}

impl<S> MutationContext<'_, S>
where
    S: TimerDeferStore,
    S::Error: Error + Send + Sync + 'static,
{
    fn key(&self, key_index: usize) -> &Key {
        &self.key_components[key_index].key
    }

    fn err(&self, op_name: &str, e: S::Error) -> Report {
        color_eyre::eyre::eyre!("Op #{} {} failed: {e:?}", self.op_idx, op_name)
    }

    async fn defer_first(
        &self,
        model: &mut TimerDeferModel,
        op: &TimerDeferOperation,
        key_index: usize,
        (time, tag): (CompactDateTime, i32),
    ) -> color_eyre::Result<()> {
        let key = self.key(key_index);
        let trigger = create_test_trigger(key, time, tag);
        model.apply(op, self.key_components);
        self.store
            .defer_first_timer(&trigger)
            .await
            .map_err(|e| self.err("DeferFirst", e))
    }

    async fn defer_additional(
        &self,
        model: &mut TimerDeferModel,
        op: &TimerDeferOperation,
        key_index: usize,
        (time, tag): (CompactDateTime, i32),
    ) -> color_eyre::Result<()> {
        let key = self.key(key_index);
        let trigger = create_test_trigger(key, time, tag);
        model.apply(op, self.key_components);
        self.store
            .defer_additional_timer(&trigger)
            .await
            .map_err(|e| self.err("DeferAdditional", e))
    }

    async fn append(
        &self,
        model: &mut TimerDeferModel,
        op: &TimerDeferOperation,
        key_index: usize,
        (time, tag): (CompactDateTime, i32),
    ) -> color_eyre::Result<()> {
        let key = self.key(key_index);
        let trigger = create_test_trigger(key, time, tag);
        model.apply(op, self.key_components);
        self.store
            .append_deferred_timer(&trigger)
            .await
            .map_err(|e| self.err("Append", e))
    }

    async fn remove(
        &self,
        model: &mut TimerDeferModel,
        op: &TimerDeferOperation,
        key_index: usize,
        time: CompactDateTime,
    ) -> color_eyre::Result<()> {
        let key = self.key(key_index);
        model.apply(op, self.key_components);
        self.store
            .remove_deferred_timer(key, time)
            .await
            .map_err(|e| self.err("Remove", e))
    }

    async fn set_retry_count(
        &self,
        model: &mut TimerDeferModel,
        op: &TimerDeferOperation,
        key_index: usize,
        retry_count: u32,
    ) -> color_eyre::Result<()> {
        let key = self.key(key_index);
        model.apply(op, self.key_components);
        self.store
            .set_retry_count(key, retry_count)
            .await
            .map_err(|e| self.err("SetRetryCount", e))
    }

    async fn delete_key(
        &self,
        model: &mut TimerDeferModel,
        op: &TimerDeferOperation,
        key_index: usize,
    ) -> color_eyre::Result<()> {
        let key = self.key(key_index);
        model.apply(op, self.key_components);
        self.store
            .delete_key(key)
            .await
            .map_err(|e| self.err("DeleteKey", e))
    }

    async fn seed_legacy(
        &self,
        model: &mut TimerDeferModel,
        op: &TimerDeferOperation,
        key_index: usize,
        clustering_times: &[CompactDateTime],
        retry_count: Option<u32>,
    ) -> color_eyre::Result<()> {
        let key = self.key(key_index);
        model.apply(op, self.key_components);
        // Trait-level emulation: memory stores reach the same semantic state
        // via append + set_retry_count. Cassandra `invariant_tests` overrides
        // this path with raw CQL that leaves `next_timer = NULL` to exercise
        // the real legacy state.
        for &time in clustering_times {
            let trigger = create_test_trigger(key, time, 0);
            self.store
                .append_deferred_timer(&trigger)
                .await
                .map_err(|e| self.err("SeedLegacy/Append", e))?;
        }
        if let Some(rc) = retry_count {
            self.store
                .set_retry_count(key, rc)
                .await
                .map_err(|e| self.err("SeedLegacy/SetRetryCount", e))?;
        }
        Ok(())
    }
}

/// Handles mutation operations by applying to model and executing on store.
async fn apply_mutation_operation<S>(
    store: &S,
    model: &mut TimerDeferModel,
    op: &TimerDeferOperation,
    op_idx: usize,
    key_components: &[TestKeyComponents],
) -> color_eyre::Result<()>
where
    S: TimerDeferStore,
    S::Error: Error + Send + Sync + 'static,
{
    let ctx = MutationContext {
        store,
        op_idx,
        key_components,
    };

    match op {
        TimerDeferOperation::DeferFirst {
            key_index,
            time,
            tag,
        } => ctx.defer_first(model, op, *key_index, (*time, *tag)).await,
        TimerDeferOperation::DeferAdditional {
            key_index,
            time,
            tag,
        } => {
            ctx.defer_additional(model, op, *key_index, (*time, *tag))
                .await
        }
        TimerDeferOperation::CompleteRetrySuccess { key_index, time } => {
            apply_complete_retry(store, model, *key_index, *time, op_idx, op, key_components).await
        }
        TimerDeferOperation::IncrementRetryCount {
            key_index,
            current_retry_count,
        } => {
            apply_increment_retry(
                store,
                model,
                *key_index,
                *current_retry_count,
                op_idx,
                op,
                key_components,
            )
            .await
        }
        TimerDeferOperation::Append {
            key_index,
            time,
            tag,
        } => ctx.append(model, op, *key_index, (*time, *tag)).await,
        TimerDeferOperation::Remove { key_index, time } => {
            ctx.remove(model, op, *key_index, *time).await
        }
        TimerDeferOperation::SetRetryCount {
            key_index,
            retry_count,
        } => {
            ctx.set_retry_count(model, op, *key_index, *retry_count)
                .await
        }
        TimerDeferOperation::DeleteKey(key_index) => ctx.delete_key(model, op, *key_index).await,
        TimerDeferOperation::SeedLegacy {
            key_index,
            clustering_times,
            retry_count,
        } => {
            ctx.seed_legacy(model, op, *key_index, clustering_times, *retry_count)
                .await
        }
        _ => Err(color_eyre::eyre::eyre!(
            "Internal error: mutation operation expected"
        )),
    }
}

/// Applies a single operation to both store and model, verifying results.
pub(super) async fn apply_operation<S>(
    store: &S,
    model: &mut TimerDeferModel,
    op: &TimerDeferOperation,
    op_idx: usize,
    key_components: &[TestKeyComponents],
) -> color_eyre::Result<()>
where
    S: TimerDeferStore,
    S::Error: Error + Send + Sync + 'static,
{
    match op {
        TimerDeferOperation::GetNext(_) | TimerDeferOperation::IsDeferred(_) => {
            apply_query_operation(store, model, op, op_idx, key_components).await
        }
        _ => apply_mutation_operation(store, model, op, op_idx, key_components).await,
    }
}
