//! The reference model of the message defer store property. It holds the
//! state that the store must report after each operation.

use super::{DeferOperation, TestKeyComponents};
use crate::{Key, Offset};
use ahash::HashMap;
use std::collections::BTreeSet;
use std::num::NonZeroUsize;
use std::sync::Arc;

/// Reference model for defer store behavior.
///
/// Uses simple data structures to track expected state:
/// - `BTreeSet<Offset>` for offsets (maintains FIFO ordering)
/// - `Option<u32>` for `retry_count` (represents Cassandra static column NULL
///   state)
///
/// A key can exist in the model with an empty offset set, representing
/// a Cassandra partition with only the static `retry_count` column set
/// (created via `set_retry_count` on a non-existent key).
#[derive(Clone, Debug)]
pub struct DeferModel {
    /// Map from message key to (offsets, `retry_count`).
    ///
    /// States:
    /// - Key not present: Key has no deferred messages
    /// - `retry_count = None`: Retry count not explicitly set (reads as 0)
    /// - `retry_count = Some(n)`: Retry count explicitly set to `n`
    /// - Empty offsets: Key exists but has no deferred offsets
    keys: HashMap<Key, (BTreeSet<Offset>, Option<u32>)>,
}

impl Default for DeferModel {
    fn default() -> Self {
        Self::new()
    }
}

impl DeferModel {
    /// Creates a new empty defer model.
    #[must_use]
    pub fn new() -> Self {
        Self {
            keys: HashMap::default(),
        }
    }

    /// Applies an operation to the model.
    ///
    /// Requires `key_components` to resolve key indices to keys.
    pub fn apply(&mut self, op: &DeferOperation, key_components: &[TestKeyComponents]) {
        match op {
            // Queries don't modify state
            DeferOperation::GetNext(_)
            | DeferOperation::IsDeferred(_)
            | DeferOperation::OffsetsAfter { .. } => {}

            // Compound operations
            DeferOperation::DeferFirst { key_index, offset } => {
                let key = Arc::clone(&key_components[*key_index].key);
                // Set retry_count=0 and append offset
                // Note: Does NOT delete existing offsets (INSERT behavior)
                let entry = self
                    .keys
                    .entry(key)
                    .or_insert_with(|| (BTreeSet::new(), None));
                entry.0.insert(*offset);
                entry.1 = Some(0);
            }
            DeferOperation::DeferAdditional { key_index, offset } => {
                let key = Arc::clone(&key_components[*key_index].key);
                // Append offset without modifying retry_count
                let entry = self.keys.entry(key).or_insert_with(|| {
                    // Shouldn't happen (should use DeferFirst first), but
                    // handle gracefully
                    (BTreeSet::new(), Some(0))
                });
                entry.0.insert(*offset);
            }
            DeferOperation::CompleteThrough {
                key_index,
                through,
                retry_count,
            } => {
                let key = &key_components[*key_index].key;
                if let Some(entry) = self.keys.get_mut(key.as_ref()) {
                    entry.0.retain(|offset| offset > through);
                    if entry.0.is_empty() {
                        // No offset remains, so the key has no state.
                        self.keys.remove(key.as_ref());
                    } else {
                        entry.1 = Some(*retry_count);
                    }
                }
            }
            DeferOperation::IncrementRetryCount {
                key_index,
                current_retry_count,
            } => {
                let key = &key_components[*key_index].key;
                // No-op on a key with no offsets — production never increments
                // without an active deferred message; creating an orphan entry
                // violates "no entry after all messages are processed."
                let new_count = current_retry_count.saturating_add(1);
                if let Some(entry) = self.keys.get_mut(key.as_ref()) {
                    entry.1 = Some(new_count);
                }
            }

            // Primitive operations
            DeferOperation::Append { key_index, offset } => {
                let key = Arc::clone(&key_components[*key_index].key);
                let entry = self.keys.entry(key).or_insert_with(|| {
                    // When creating a new key, retry_count defaults to None
                    (BTreeSet::new(), None)
                });
                entry.0.insert(*offset);
            }
            DeferOperation::SetRetryCount {
                key_index,
                retry_count,
            } => {
                let key = &key_components[*key_index].key;
                // No-op on a key with no offsets — production never sets
                // retry_count without an active deferred message; creating an
                // orphan entry violates "no entry after all messages are
                // processed." Cassandra's blind UPDATE may still create a
                // transient orphan static, but it gets wiped on the next
                // defer_*_message.
                if let Some(entry) = self.keys.get_mut(key.as_ref()) {
                    entry.1 = Some(*retry_count);
                }
            }
            DeferOperation::DeleteKey(key_index) => {
                let key = &key_components[*key_index].key;
                self.keys.remove(key.as_ref());
            }
            DeferOperation::SeedLegacy {
                key_index,
                clustering_offsets,
                retry_count,
            } => {
                let key = Arc::clone(&key_components[*key_index].key);
                let entry = self
                    .keys
                    .entry(key)
                    .or_insert_with(|| (BTreeSet::new(), None));
                for offset in clustering_offsets {
                    entry.0.insert(*offset);
                }
                entry.1 = *retry_count;
            }
        }
    }

    /// The live offsets of a key.
    #[must_use]
    pub fn offsets(&self, key: &Key) -> Option<&BTreeSet<Offset>> {
        self.keys.get(key.as_ref()).map(|(offsets, _)| offsets)
    }

    /// Gets the next deferred message for a key.
    ///
    /// Returns `None` if the key has no offsets, even if `retry_count` is set.
    ///
    /// When returning a value, converts NULL `retry_count` (None) to 0,
    /// matching the store behavior in `get_next_deferred_message`.
    #[must_use]
    pub fn get_next(&self, key: &Key) -> Option<(Offset, u32)> {
        self.keys
            .get(key.as_ref())
            .and_then(|(offsets, retry_count)| {
                // Only return a result if there are actual offsets (BTreeSet
                // iteration is ordered) Convert None (NULL) to 0 to match store
                // read behavior
                offsets
                    .iter()
                    .next()
                    .map(|&offset| (offset, retry_count.unwrap_or(0)))
            })
    }

    /// The live offsets of a key above `after`, in order, at most `limit`.
    #[must_use]
    pub fn offsets_after(&self, key: &Key, after: Offset, limit: NonZeroUsize) -> Vec<Offset> {
        self.offsets(key)
            .into_iter()
            .flatten()
            .filter(|&&offset| offset > after)
            .take(limit.get())
            .copied()
            .collect()
    }

    /// Checks if a key is deferred.
    ///
    /// Returns `retry_count` if the key has offsets, `None` otherwise.
    #[must_use]
    pub fn is_deferred(&self, key: &Key) -> Option<u32> {
        self.get_next(key).map(|(_, retry_count)| retry_count)
    }

    /// Returns `true` when the model has no logical state for the key — no
    /// offsets and no retry count. Used by the no-orphan invariant to check
    /// that Cassandra has fully wiped the partition.
    #[must_use]
    pub fn has_no_state(&self, key: &Key) -> bool {
        !self.keys.contains_key(key.as_ref())
    }
}
