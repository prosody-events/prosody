//! The write-through cache that the Cassandra defer stores of one consumer
//! share.

use crate::Key;
use quick_cache::sync::Cache;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

/// The source of assignment numbers. Each view takes a number that no other
/// view in the process has.
static NEXT_ASSIGNMENT: AtomicU64 = AtomicU64::new(0);

/// The entries of every view, keyed by assignment number and message key.
type Entries<V> = Arc<Cache<(u64, Key), Cached<V>>>;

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
pub(crate) struct SharedCache<V>(Entries<V>);

/// The view of one partition assignment into a [`SharedCache`].
///
/// Invariant: a live entry equals the Cassandra cells that it mirrors.
/// - A view reads only the entries that it or its clones wrote. So it never
///   reads a value from an earlier assignment, which another consumer can
///   change while the partition is away.
/// - [`Self::write`] keeps no entry while the write runs, and sets the new
///   value only after the write succeeds.
/// - [`Cached`] expires an entry no later than its cells.
///
/// Only [`Self::read`] and [`Self::write`] set an entry.
#[derive(Clone)]
pub(crate) struct AssignmentCache<V> {
    entries: Entries<V>,
    assignment: u64,
}

/// A cached value and the earliest instant at which a Cassandra cell that it
/// mirrors can expire. `None` means that no mirrored cell expires.
#[derive(Clone, Debug)]
pub(crate) struct Cached<V> {
    pub(crate) value: V,
    expires: Option<Instant>,
}

impl<V: Clone> SharedCache<V> {
    /// Creates a cache that holds at most `capacity` entries.
    pub(crate) fn new(capacity: usize) -> Self {
        Self(Arc::new(Cache::new(capacity)))
    }

    /// A view for one new partition assignment.
    pub(crate) fn assignment(&self) -> AssignmentCache<V> {
        AssignmentCache {
            entries: Arc::clone(&self.0),
            assignment: NEXT_ASSIGNMENT.fetch_add(1, Ordering::Relaxed),
        }
    }
}

impl<V: Clone> AssignmentCache<V> {
    /// The cached value of `key`. An expired entry counts as a miss.
    pub(crate) fn get(&self, key: &Key) -> Option<Cached<V>> {
        let cached = self.entries.get(&self.slot(key))?;
        let live = cached
            .expires
            .is_none_or(|expires| Instant::now() < expires);
        live.then_some(cached)
    }

    /// The value of `key` from the cache. On a miss, `read` gives the value
    /// from Cassandra, and the cache keeps it.
    pub(crate) async fn read<E>(
        &self,
        key: &Key,
        read: impl Future<Output = Result<Cached<V>, E>>,
    ) -> Result<Cached<V>, E> {
        if let Some(cached) = self.get(key) {
            return Ok(cached);
        }
        let cached = read.await?;
        self.entries.insert(self.slot(key), cached.clone());
        Ok(cached)
    }

    /// Runs `write`, which changes the cells of `key` to `next`.
    ///
    /// The entry is gone while the write runs, and holds `next` only after the
    /// write succeeds. So a write that fails, times out after Cassandra
    /// applied it, or is dropped leaves a miss, and the next read goes to
    /// Cassandra.
    pub(crate) async fn write<T, E>(
        &self,
        key: &Key,
        next: Cached<V>,
        write: impl Future<Output = Result<T, E>>,
    ) -> Result<T, E> {
        self.entries.remove(&self.slot(key));
        let output = write.await?;
        self.entries.insert(self.slot(key), next);
        Ok(output)
    }

    /// Forgets the value of `key`. Tests use it to make the next read go to
    /// Cassandra.
    #[cfg(test)]
    pub(crate) fn remove(&self, key: &Key) {
        self.entries.remove(&self.slot(key));
    }

    fn slot(&self, key: &Key) -> (u64, Key) {
        (self.assignment, Arc::clone(key))
    }
}

impl<V> Cached<V> {
    /// A value whose cells never expire, such as the value of a deleted key.
    pub(crate) fn lasting(value: V) -> Self {
        Self {
            value,
            expires: None,
        }
    }

    /// A value from a read that started at `start`. `ttls` holds the
    /// remaining TTL, in seconds, of each cell that the read returned.
    pub(crate) fn read(
        value: V,
        start: Instant,
        ttls: impl IntoIterator<Item = Option<i32>>,
    ) -> Self {
        let expires = ttls
            .into_iter()
            .flatten()
            .filter_map(|ttl| expiry(start, ttl));
        Self {
            value,
            expires: expires.min(),
        }
    }

    /// `value` with the expiry of `self`.
    pub(crate) fn with<U>(&self, value: U) -> Cached<U> {
        Cached {
            value,
            expires: self.expires,
        }
    }

    /// The value that a write of cells with a TTL of `ttl` seconds leaves.
    /// Call it before the write starts. The cells that the write does not
    /// change keep the expiry of `self`.
    pub(crate) fn then<U>(&self, value: U, ttl: i32) -> Cached<U> {
        let written = expiry(Instant::now(), ttl);
        Cached {
            value,
            expires: self.expires.into_iter().chain(written).min(),
        }
    }
}

/// The expiry of a cell with `ttl` seconds left at `start`. A TTL of zero or
/// less never expires.
fn expiry(start: Instant, ttl: i32) -> Option<Instant> {
    let seconds = u64::try_from(ttl).unwrap_or(0);
    start
        .checked_add(Duration::from_secs(seconds))
        .filter(|_| seconds > 0)
}

#[cfg(test)]
mod tests;
