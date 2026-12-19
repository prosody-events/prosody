//! The reference model of the timer defer store property. It holds the
//! state that the store must report after each operation.

use super::{TestKeyComponents, TimerDeferOperation};
use crate::Key;
use crate::timers::datetime::CompactDateTime;
use ahash::HashMap;
use std::collections::BTreeMap;
use std::sync::Arc;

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
                    // Shouldn't happen (should use DeferFirst first), but
                    // handle gracefully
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
                // Only return a result if there are actual timers (BTreeSet
                // iteration is ordered) Convert None (NULL) to 0 to match store
                // read behavior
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
