//! The write-through cache that the Cassandra defer stores of one consumer
//! share.

use crate::Key;
use quick_cache::sync::Cache;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

/// One bounded write-through cache for the defer stores of every partition.
///
/// The capacity bounds the whole consumer, so memory does not grow with the
/// assigned partitions. Each partition assignment reads and writes through
/// its own [`AssignmentCache`].
///
/// Removal path: the cache evicts entries at its capacity. No view reads the
/// entries of a revoked assignment again, so they stay only until eviction
/// removes them.
#[derive(Clone, Debug)]
pub(crate) struct SharedCache<V> {
    inner: Arc<Inner<V>>,
}

/// The view of one partition assignment into a [`SharedCache`].
///
/// Invariant: a view reads only the entries that it or its clones wrote.
/// Each new assignment of a partition gets a new view. So it never reads a
/// value from an earlier assignment, which another consumer can make stale
/// while the partition is away.
#[derive(Clone)]
pub(crate) struct AssignmentCache<V> {
    inner: Arc<Inner<V>>,
    assignment: u64,
}

#[derive(Debug)]
struct Inner<V> {
    entries: Cache<(u64, Key), V>,
    next_assignment: AtomicU64,
}

impl<V: Clone> SharedCache<V> {
    /// Creates a cache that holds at most `capacity` entries.
    pub(crate) fn new(capacity: usize) -> Self {
        Self {
            inner: Arc::new(Inner {
                entries: Cache::new(capacity),
                next_assignment: AtomicU64::new(0),
            }),
        }
    }

    /// A view for one new partition assignment.
    pub(crate) fn assignment(&self) -> AssignmentCache<V> {
        AssignmentCache {
            inner: Arc::clone(&self.inner),
            assignment: self.inner.next_assignment.fetch_add(1, Ordering::Relaxed),
        }
    }
}

impl<V: Clone> AssignmentCache<V> {
    /// The cached value of `key`, or `None` when the view holds no value.
    pub(crate) fn get(&self, key: &Key) -> Option<V> {
        self.inner.entries.get(&(self.assignment, Arc::clone(key)))
    }

    /// Caches `value` for `key`.
    pub(crate) fn insert(&self, key: &Key, value: V) {
        self.inner
            .entries
            .insert((self.assignment, Arc::clone(key)), value);
    }

    /// Forgets the value of `key`. Tests use it to make the next read go to
    /// Cassandra.
    #[cfg(test)]
    pub(crate) fn remove(&self, key: &Key) {
        self.inner
            .entries
            .remove(&(self.assignment, Arc::clone(key)));
    }
}

#[cfg(test)]
mod tests;
