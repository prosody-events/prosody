//! The generated input of the message defer store property: the keys of a
//! trial and the sequence of operations on them.

use super::DeferModel;
use crate::{Key, Offset};
use ahash::HashSet;
use quickcheck::{Arbitrary, Gen};
use std::collections::BTreeSet;
use std::num::NonZeroUsize;
use std::sync::Arc;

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
    pub(super) fn new(index: usize) -> Self {
        Self {
            key: Arc::from(format!("test-key-{index}")),
        }
    }
}

/// Operations that can be performed on the defer store.
///
/// Operations reference keys by index into `DeferTestInput.key_components`.
#[derive(Clone, Debug)]
pub enum DeferOperation {
    /// Get the next deferred message for a key.
    GetNext(usize),
    /// Check if a key is deferred.
    IsDeferred(usize),
    /// Read the live offsets after one offset.
    OffsetsAfter {
        /// Index into `key_components`.
        key_index: usize,
        /// The offset before the first offset read.
        after: Offset,
        /// The most offsets to read.
        limit: NonZeroUsize,
    },
    /// Defer first message for a key (compound operation).
    DeferFirst {
        /// Index into `key_components`.
        key_index: usize,
        /// Offset to defer.
        offset: Offset,
    },
    /// Defer additional message for an already-deferred key (compound
    /// operation).
    DeferAdditional {
        /// Index into `key_components`.
        key_index: usize,
        /// Offset to defer.
        offset: Offset,
    },
    /// Remove each offset up to a bound (compound operation).
    CompleteThrough {
        /// Index into `key_components`.
        key_index: usize,
        /// The last offset to remove.
        through: Offset,
        /// The retry count of the entry after the bound.
        retry_count: u32,
    },
    /// Increment retry count (compound operation).
    IncrementRetryCount {
        /// Index into `key_components`.
        key_index: usize,
        /// Current retry count.
        current_retry_count: u32,
    },
    /// Append a new offset for a key (primitive operation).
    Append {
        /// Index into `key_components`.
        key_index: usize,
        /// Offset to append.
        offset: Offset,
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
    /// `next_offset`, plus optional static `retry_count`. Generator emits this
    /// only as the first op for a key. Exercises the lazy on-read repair path.
    SeedLegacy {
        /// Index into `key_components`.
        key_index: usize,
        /// Clustering offsets to insert without populating `next_offset`.
        clustering_offsets: Vec<Offset>,
        /// Optional static `retry_count` to set (orphan legacy state).
        retry_count: Option<u32>,
    },
}

/// Test input containing isolated key components and operations.
#[derive(Clone, Debug)]
pub struct DeferTestInput {
    /// Pool of key components used by operations in this trial.
    /// Operations reference these by index.
    pub key_components: Vec<TestKeyComponents>,
    /// Sequence of operations to apply.
    pub operations: Vec<DeferOperation>,
}

impl Arbitrary for DeferTestInput {
    fn arbitrary(g: &mut Gen) -> Self {
        // Generate 3-5 unique key components for this trial
        let key_count = (usize::arbitrary(g) % 3) + 3;
        let key_components: Vec<TestKeyComponents> =
            (0..key_count).map(TestKeyComponents::new).collect();

        // Generate 20-50 operations using these keys
        let op_count = (usize::arbitrary(g) % 30) + 20;
        let mut operations = Vec::with_capacity(op_count);

        // Track which key indices have had DeferFirst called to avoid calling
        // it multiple times
        let mut deferred_indices = HashSet::default();
        // Keys that have been touched by any op; SeedLegacy may only fire
        // against an untouched key (the plan requires it to be the first op).
        let mut touched_indices = HashSet::default();
        // The state that each generated operation leaves, so a prefix
        // removal can pick its bound among the live offsets.
        let mut model = DeferModel::new();

        for _ in 0..op_count {
            let key_index = usize::arbitrary(g) % key_components.len();

            // Helper to generate offset
            let offset = Offset::from(i64::from(u32::arbitrary(g)));

            let op = match u8::arbitrary(g) % 100 {
                // Compound operations (60%)
                0..=14 => {
                    // DeferFirst (15%) - only if not already deferred; 10% of
                    // those become SeedLegacy (the legacy on-read repair arm).
                    if deferred_indices.contains(&key_index) {
                        // Use DeferAdditional instead
                        DeferOperation::DeferAdditional { key_index, offset }
                    } else {
                        deferred_indices.insert(key_index);
                        if !touched_indices.contains(&key_index) && u8::arbitrary(g) % 10 == 0 {
                            let count = (usize::arbitrary(g) % 3) + 1;
                            let mut seeded = BTreeSet::new();
                            for _ in 0..count {
                                seeded.insert(Offset::from(i64::from(u32::arbitrary(g))));
                            }
                            // Always Some: a realistic pre-migration partition
                            // was written via `defer_first_message` (which sets
                            // retry_count=0) before any `append`, so
                            // retry_count is always populated. The plan
                            // deliberately treats (next_*=NULL,
                            // retry_count=NULL) as "truly empty".
                            let retry_count = Some(u32::arbitrary(g) % 20);
                            DeferOperation::SeedLegacy {
                                key_index,
                                clustering_offsets: seeded.into_iter().collect(),
                                retry_count,
                            }
                        } else {
                            DeferOperation::DeferFirst { key_index, offset }
                        }
                    }
                }
                15..=29 => {
                    // DeferAdditional (15%)
                    DeferOperation::DeferAdditional { key_index, offset }
                }
                30..=44 | 85..=89 => {
                    // CompleteThrough (20%)
                    let live = model.offsets(&key_components[key_index].key);
                    DeferOperation::CompleteThrough {
                        key_index,
                        through: through(g, live, offset),
                        retry_count: u32::arbitrary(g) % 20,
                    }
                }
                45..=59 => {
                    // IncrementRetryCount (15%)
                    let current_retry_count = u32::arbitrary(g) % 10;
                    DeferOperation::IncrementRetryCount {
                        key_index,
                        current_retry_count,
                    }
                }

                // Queries (20%)
                60..=64 => {
                    // GetNext (5%)
                    DeferOperation::GetNext(key_index)
                }
                65..=69 => {
                    // OffsetsAfter (5%), from a live offset as a fire reads
                    let live = model.offsets(&key_components[key_index].key);
                    DeferOperation::OffsetsAfter {
                        key_index,
                        after: through(g, live, offset),
                        limit: NonZeroUsize::MIN.saturating_add(usize::arbitrary(g) % 4),
                    }
                }
                70..=79 => {
                    // IsDeferred (10%)
                    DeferOperation::IsDeferred(key_index)
                }

                // Primitive operations (20%)
                80..=84 => {
                    // Append (5%)
                    DeferOperation::Append { key_index, offset }
                }
                90..=94 => {
                    // SetRetryCount (5%)
                    let retry_count = u32::arbitrary(g) % 20;
                    DeferOperation::SetRetryCount {
                        key_index,
                        retry_count,
                    }
                }
                _ => {
                    // DeleteKey (5%) - clear from deferred_indices
                    deferred_indices.remove(&key_index);
                    DeferOperation::DeleteKey(key_index)
                }
            };
            touched_indices.insert(key_index);
            model.apply(&op, &key_components);
            operations.push(op);
        }

        Self {
            key_components,
            operations,
        }
    }
}

/// One of the `live` offsets, or an offset past the last: the bound of a
/// prefix removal, or the start of an offset read. A key with no live
/// offset takes `fallback`.
fn through(g: &mut Gen, live: Option<&BTreeSet<Offset>>, fallback: Offset) -> Offset {
    let Some(offsets) = live else {
        return fallback;
    };
    let index = usize::arbitrary(g) % (offsets.len() + 1);
    match (offsets.iter().nth(index), offsets.last()) {
        (Some(&offset), _) => offset,
        (None, Some(&last)) => last.saturating_add(i64::from(u8::arbitrary(g)) + 1),
        (None, None) => fallback,
    }
}
