//! The generated input of the timer defer store property: the keys of a
//! trial and the sequence of operations on them.

use crate::Key;
use crate::timers::datetime::CompactDateTime;
use ahash::HashSet;
use chrono::Utc;
use quickcheck::{Arbitrary, Gen};
use std::collections::BTreeSet;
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

        // Track which key indices have had DeferFirst called to avoid calling
        // it multiple times
        let mut deferred_indices = HashSet::default();
        // Keys that have been touched by any op; SeedLegacy may only fire
        // against an untouched key (the plan requires it to be the first op).
        let mut touched_indices = HashSet::default();

        for _ in 0..op_count {
            let key_index = usize::arbitrary(g) % key_components.len();

            // Bounded time generation: current time ± 30 days.
            // Mirrors timers/store/tests/mod.rs to avoid the Cassandra 2038
            // expiration limit (CASSANDRA-14092) when running against real
            // Cassandra.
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
