//! Property-based tests for timer defer store operations.
//!
//! Tests the `TimerDeferStore` trait using a simple reference model to verify
//! correctness across both memory and Cassandra implementations.

use crate::Key;
use crate::consumer::middleware::defer::timer::store::{
    TimerDeferStore, TimerRetryCompletionResult,
};
use crate::otel::SpanRelation;
use crate::timers::TimerType;
use crate::timers::Trigger;
use crate::timers::datetime::CompactDateTime;
use ahash::{HashMap, HashSet};
use chrono::Utc;
use color_eyre::eyre::Report;
use quickcheck::{Arbitrary, Gen};
use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::sync::Arc;
use tracing::Span;

/// Test helper holding a message key.
///
/// Since stores are now constructed per-segment via the provider pattern,
/// tests only need to track the message key. The model uses the key directly
/// as the identifier.
#[derive(Clone, Debug)]
pub struct TestKeyComponents {
    /// Message key (business key for ordering).
    pub key: Key,
}

impl TestKeyComponents {
    /// Creates test key components with the given index for uniqueness.
    fn new(index: usize) -> Self {
        Self {
            key: Arc::from(format!("timer-test-key-{index}")),
        }
    }
}

/// Operations that can be performed on the timer defer store.
///
/// Operations reference keys by index into
/// `TimerDeferTestInput.key_components`.
#[derive(Clone, Debug)]
pub enum TimerDeferOperation {
    /// Get the next deferred timer for a key.
    GetNext(usize),
    /// Check if a key is deferred.
    IsDeferred(usize),
    /// Defer first timer for a key (compound operation).
    DeferFirst {
        /// Index into `key_components`.
        key_index: usize,
        /// Timer original time.
        time: CompactDateTime,
        /// Timer tag.
        tag: i32,
    },
    /// Defer additional timer for an already-deferred key (compound operation).
    DeferAdditional {
        /// Index into `key_components`.
        key_index: usize,
        /// Timer original time.
        time: CompactDateTime,
        /// Timer tag.
        tag: i32,
    },
    /// Complete successful retry (compound operation).
    CompleteRetrySuccess {
        /// Index into `key_components`.
        key_index: usize,
        /// Time of the timer that was successfully retried.
        time: CompactDateTime,
    },
    /// Increment retry count (compound operation).
    IncrementRetryCount {
        /// Index into `key_components`.
        key_index: usize,
        /// Current retry count.
        current_retry_count: u32,
    },
    /// Append a new timer for a key (primitive operation).
    Append {
        /// Index into `key_components`.
        key_index: usize,
        /// Timer original time.
        time: CompactDateTime,
        /// Timer tag.
        tag: i32,
    },
    /// Remove a timer for a key (primitive operation).
    Remove {
        /// Index into `key_components`.
        key_index: usize,
        /// Time of the timer to remove.
        time: CompactDateTime,
    },
    /// Set retry count for a key (hidden primitive operation).
    SetRetryCount {
        /// Index into `key_components`.
        key_index: usize,
        /// New retry count.
        retry_count: u32,
    },
    /// Delete all data for a key (hidden primitive operation).
    DeleteKey(usize),
    /// Seed a pre-migration legacy partition: clustering rows written without
    /// `next_timer`, plus optional static `retry_count`. Generator emits this
    /// only as the first op for a key. Exercises the lazy on-read repair path.
    SeedLegacy {
        /// Index into `key_components`.
        key_index: usize,
        /// Clustering times to insert without populating `next_timer`.
        clustering_times: Vec<CompactDateTime>,
        /// Optional static `retry_count` to set (orphan legacy state).
        retry_count: Option<u32>,
    },
}

/// Test input containing isolated key components and operations.
#[derive(Clone, Debug)]
pub struct TimerDeferTestInput {
    /// Pool of key components used by operations in this trial.
    /// Operations reference these by index.
    pub key_components: Vec<TestKeyComponents>,
    /// Sequence of operations to apply.
    pub operations: Vec<TimerDeferOperation>,
}

impl Arbitrary for TimerDeferTestInput {
    fn arbitrary(g: &mut Gen) -> Self {
        // Generate 3-5 unique key components for this trial
        let key_count = (usize::arbitrary(g) % 3) + 3;
        let key_components: Vec<TestKeyComponents> =
            (0..key_count).map(TestKeyComponents::new).collect();

        // Generate 20-50 operations using these keys
        let op_count = (usize::arbitrary(g) % 30) + 20;
        let mut operations = Vec::with_capacity(op_count);

        // Track which key indices have had DeferFirst called to avoid calling it
        // multiple times
        let mut deferred_indices = HashSet::default();
        // Keys that have been touched by any op; SeedLegacy may only fire
        // against an untouched key (the plan requires it to be the first op).
        let mut touched_indices = HashSet::default();

        for _ in 0..op_count {
            let key_index = usize::arbitrary(g) % key_components.len();

            // Bounded time generation: current time ± 30 days.
            // Mirrors timers/store/tests/mod.rs to avoid the Cassandra 2038
            // expiration limit (CASSANDRA-14092) when running against real Cassandra.
            let offset_seconds = i64::arbitrary(g) % (30 * 24 * 60 * 60);
            let now = Utc::now().timestamp() as u32;
            let unsigned_offset = (offset_seconds.unsigned_abs() % u64::from(u32::MAX)) as u32;
            let time = CompactDateTime::from(now.saturating_add(unsigned_offset));
            let tag = i32::arbitrary(g);

            let op = match u8::arbitrary(g) % 100 {
                // Compound operations (60%)
                0..=14 => {
                    // DeferFirst (15%) - only if not already deferred; 10% of
                    // those become SeedLegacy (the legacy on-read repair arm).
                    if deferred_indices.contains(&key_index) {
                        // Use DeferAdditional instead
                        TimerDeferOperation::DeferAdditional {
                            key_index,
                            time,
                            tag,
                        }
                    } else {
                        deferred_indices.insert(key_index);
                        if !touched_indices.contains(&key_index) && u8::arbitrary(g) % 10 == 0 {
                            let count = (usize::arbitrary(g) % 3) + 1;
                            let mut seeded = BTreeSet::new();
                            for _ in 0..count {
                                let off = i64::arbitrary(g) % (30 * 24 * 60 * 60);
                                let unsigned = (off.unsigned_abs() % u64::from(u32::MAX)) as u32;
                                seeded.insert(CompactDateTime::from(now.saturating_add(unsigned)));
                            }
                            // Always Some: realistic pre-migration partitions
                            // had retry_count set by defer_first_timer. The
                            // plan treats (NULL, NULL) as truly empty.
                            let retry_count = Some(u32::arbitrary(g) % 20);
                            TimerDeferOperation::SeedLegacy {
                                key_index,
                                clustering_times: seeded.into_iter().collect(),
                                retry_count,
                            }
                        } else {
                            TimerDeferOperation::DeferFirst {
                                key_index,
                                time,
                                tag,
                            }
                        }
                    }
                }
                15..=29 => {
                    // DeferAdditional (15%)
                    TimerDeferOperation::DeferAdditional {
                        key_index,
                        time,
                        tag,
                    }
                }
                30..=44 => {
                    // CompleteRetrySuccess (15%)
                    TimerDeferOperation::CompleteRetrySuccess { key_index, time }
                }
                45..=59 => {
                    // IncrementRetryCount (15%)
                    let current_retry_count = u32::arbitrary(g) % 10;
                    TimerDeferOperation::IncrementRetryCount {
                        key_index,
                        current_retry_count,
                    }
                }

                // Queries (20%)
                60..=69 => {
                    // GetNext (10%)
                    TimerDeferOperation::GetNext(key_index)
                }
                70..=79 => {
                    // IsDeferred (10%)
                    TimerDeferOperation::IsDeferred(key_index)
                }

                // Primitive operations (20%)
                80..=84 => {
                    // Append (5%)
                    TimerDeferOperation::Append {
                        key_index,
                        time,
                        tag,
                    }
                }
                85..=89 => {
                    // Remove (5%)
                    TimerDeferOperation::Remove { key_index, time }
                }
                90..=94 => {
                    // SetRetryCount (5%)
                    let retry_count = u32::arbitrary(g) % 20;
                    TimerDeferOperation::SetRetryCount {
                        key_index,
                        retry_count,
                    }
                }
                _ => {
                    // DeleteKey (5%) - clear from deferred_indices
                    deferred_indices.remove(&key_index);
                    TimerDeferOperation::DeleteKey(key_index)
                }
            };
            touched_indices.insert(key_index);
            operations.push(op);
        }

        Self {
            key_components,
            operations,
        }
    }
}

/// The tag of each deferred timer of a key, by time. A legacy seed has no tag.
type Tags = BTreeMap<CompactDateTime, Option<i32>>;

/// Reference model for timer defer store behavior.
///
/// Uses simple data structures to track expected state:
/// - `BTreeMap<CompactDateTime, Option<i32>>` for timers and their tags
///   (maintains FIFO ordering by time). A legacy seed has no tag.
/// - `Option<u32>` for `retry_count` (represents Cassandra static column NULL
///   state)
///
/// A key can exist in the model with an empty timer set, representing
/// a Cassandra partition with only the static `retry_count` column set
/// (created via `set_retry_count` on a non-existent key).
#[derive(Clone, Debug)]
pub struct TimerDeferModel {
    /// Map from message key to (tags by timer time, `retry_count`).
    ///
    /// States:
    /// - Key not present: Key has no deferred timers
    /// - `retry_count = None`: Retry count not explicitly set (reads as 0)
    /// - `retry_count = Some(n)`: Retry count explicitly set to `n`
    /// - Empty timers: Key exists but has no deferred timers
    keys: HashMap<Key, (Tags, Option<u32>)>,
}

impl Default for TimerDeferModel {
    fn default() -> Self {
        Self::new()
    }
}

impl TimerDeferModel {
    /// Creates a new empty timer defer model.
    #[must_use]
    pub fn new() -> Self {
        Self {
            keys: HashMap::default(),
        }
    }

    /// Applies an operation to the model.
    ///
    /// Requires `key_components` to resolve key indices to keys.
    pub fn apply(&mut self, op: &TimerDeferOperation, key_components: &[TestKeyComponents]) {
        match op {
            // Queries don't modify state
            TimerDeferOperation::GetNext(_) | TimerDeferOperation::IsDeferred(_) => {}

            // Compound operations
            TimerDeferOperation::DeferFirst {
                key_index,
                time,
                tag,
            } => {
                let key = Arc::clone(&key_components[*key_index].key);
                // Set retry_count=0 and append timer
                // Note: Does NOT delete existing timers (INSERT behavior)
                let entry = self
                    .keys
                    .entry(key)
                    .or_insert_with(|| (BTreeMap::new(), None));
                entry.0.insert(*time, Some(*tag));
                entry.1 = Some(0);
            }
            TimerDeferOperation::DeferAdditional {
                key_index,
                time,
                tag,
            } => {
                let key = Arc::clone(&key_components[*key_index].key);
                // Append timer without modifying retry_count
                let entry = self.keys.entry(key).or_insert_with(|| {
                    // Shouldn't happen (should use DeferFirst first), but handle gracefully
                    (BTreeMap::new(), Some(0))
                });
                entry.0.insert(*time, Some(*tag));
            }
            TimerDeferOperation::CompleteRetrySuccess { key_index, time } => {
                let key = &key_components[*key_index].key;
                if let Some(entry) = self.keys.get_mut(key.as_ref()) {
                    // Remove the timer
                    entry.0.remove(time);

                    // Check if more timers exist
                    if entry.0.is_empty() {
                        // No more timers - delete entire key
                        self.keys.remove(key.as_ref());
                    } else {
                        // More timers exist - reset retry_count to 0
                        entry.1 = Some(0);
                    }
                }
            }
            TimerDeferOperation::IncrementRetryCount {
                key_index,
                current_retry_count,
            } => {
                let key = &key_components[*key_index].key;
                // Increment retry count (saturating_add). No-op on a key with
                // no timers — production never increments without an active
                // timer, and creating an orphan entry violates the contract
                // "no entry after all timers are processed."
                let new_count = current_retry_count.saturating_add(1);
                if let Some(entry) = self.keys.get_mut(key.as_ref()) {
                    entry.1 = Some(new_count);
                }
            }

            // Primitive operations
            TimerDeferOperation::Append {
                key_index,
                time,
                tag,
            } => {
                let key = Arc::clone(&key_components[*key_index].key);
                let entry = self.keys.entry(key).or_insert_with(|| {
                    // When creating a new key, retry_count defaults to None
                    (BTreeMap::new(), None)
                });
                entry.0.insert(*time, Some(*tag));
            }
            TimerDeferOperation::Remove { key_index, time } => {
                let key = &key_components[*key_index].key;
                if let Some(entry) = self.keys.get_mut(key.as_ref()) {
                    entry.0.remove(time);
                    if entry.0.is_empty() {
                        // Once all timers for a key are processed, the entry
                        // is dead state. retry_count = 0 ≡ retry_count
                        // absent, so dropping the entry mirrors Cassandra's
                        // delete_key on min-only-row removal.
                        self.keys.remove(key.as_ref());
                    }
                }
            }
            TimerDeferOperation::SetRetryCount {
                key_index,
                retry_count,
            } => {
                let key = &key_components[*key_index].key;
                // No-op on a key with no timers — production never sets
                // retry_count without an active timer, and creating an
                // orphan entry violates the contract "no entry after all
                // timers are processed." Cassandra's blind UPDATE may still
                // create a transient orphan static, but it gets wiped on the
                // next defer_*_timer.
                if let Some(entry) = self.keys.get_mut(key.as_ref()) {
                    entry.1 = Some(*retry_count);
                }
            }
            TimerDeferOperation::DeleteKey(key_index) => {
                let key = &key_components[*key_index].key;
                self.keys.remove(key.as_ref());
            }
            TimerDeferOperation::SeedLegacy {
                key_index,
                clustering_times,
                retry_count,
            } => {
                let key = Arc::clone(&key_components[*key_index].key);
                let entry = self
                    .keys
                    .entry(key)
                    .or_insert_with(|| (BTreeMap::new(), None));
                for time in clustering_times {
                    entry.0.insert(*time, None);
                }
                entry.1 = *retry_count;
            }
        }
    }

    /// Gets the next deferred timer for a key.
    ///
    /// Returns `None` if the key has no timers, even if `retry_count` is set.
    ///
    /// When returning a value, converts NULL `retry_count` (None) to 0,
    /// matching the store behavior in `get_next_deferred_timer`.
    #[must_use]
    pub fn get_next(&self, key: &Key) -> Option<(CompactDateTime, u32)> {
        self.keys
            .get(key.as_ref())
            .and_then(|(timers, retry_count)| {
                // Only return a result if there are actual timers (BTreeSet iteration is
                // ordered) Convert None (NULL) to 0 to match store read behavior
                timers
                    .keys()
                    .next()
                    .map(|&time| (time, retry_count.unwrap_or(0)))
            })
    }

    /// The tag of the next deferred timer of a key. `None` when the key has
    /// no timers, or when a legacy seed wrote the timer without a tag.
    #[must_use]
    pub fn next_tag(&self, key: &Key) -> Option<i32> {
        let (timers, _) = self.keys.get(key.as_ref())?;
        timers.values().next().copied().flatten()
    }

    /// Checks if a key is deferred.
    ///
    /// Returns `retry_count` if the key has timers, `None` otherwise.
    #[must_use]
    pub fn is_deferred(&self, key: &Key) -> Option<u32> {
        self.get_next(key).map(|(_, retry_count)| retry_count)
    }

    /// Returns `true` when the model has no logical state for the key — no
    /// timers and no retry count. Used by the no-orphan invariant to check
    /// that Cassandra has fully wiped the partition.
    #[must_use]
    pub fn has_no_state(&self, key: &Key) -> bool {
        !self.keys.contains_key(key.as_ref())
    }
}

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

/// Checks that the store returned the tag that the model holds for the next
/// timer of `key`. A legacy row has no tag, so it takes any tag.
fn verify_tag(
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
async fn verify_final_state<S>(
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
async fn verify_completion_result<S>(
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
async fn apply_operation<S>(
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
