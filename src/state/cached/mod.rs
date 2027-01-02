//! A write-through cache of committed cell projections over durable storage.
//!
//! [`CellRead`] uses one projection for the cache probe, durable read, and
//! fill. A presence fill stores no payload. Value frames can also answer
//! presence reads.
//!
//! The cache follows five invariants:
//!
//! - **KV1 — a hit is current.** Each hit equals the requested committed
//!   projection. A failed required removal disables the cache.
//! - **KV2 — a miss is unknown.** A miss reads durable storage. A fill can
//!   cache absence. After an uncertain direct write, queries bypass the cache
//!   on that stripe until reassignment.
//! - **KV3 — scans bypass the cache.** A scan uses durable storage and does not
//!   change the cache.
//! - **KV4 — a fill cannot overwrite a newer write.** Per-key dispatch and the
//!   session operation gate serialize reads and writes. Admission and
//!   settlement do not overlap handler operations. Queries can overlap both.
//!   Query fills check a version on the blocking thread before publication.
//! - **KV5 — a successful update retains warmth.** Expiry, reassignment,
//!   clears, and cache errors can force a durable read.
//!
//! A probe error publishes nothing. A corrupt frame is overwritten as a repair.
//!
//! Mutators publish values after the durable write succeeds. Direct writes
//! remove old entries before the write. Promotion retains the expiry from the
//! stage. Cancellation during promotion disables the cache until the assignment
//! ends. A cache failure does not change the durable operation's result.
//! Required removals retry within a fixed budget.
//!
//! Each operation reads the [`CacheSlot`] once. An accepted read completes
//! its fill. A write skips publication if a failed repair disables the cache.
//! An empty slot or a disabled cache sends new operations to durable storage.
//! The admission check set then holds no proofs. The slot fills
//! at most once, with an empty keyspace. So a slot that fills partway through
//! an assignment is a fresh assignment for every key, and KV4 still holds.
//!
//! An entry must not outlive its durable cell. Direct writes use the time
//! before the write plus the collection TTL. Promotion preserves that expiry.
//! Read fills use the remaining durable TTL. All stamps round down to whole
//! seconds.

pub(crate) mod metrics;
mod read;
mod store;

use self::metrics::CellMetrics;
use super::cell::{Committed, Values};
use super::cell_key::CellKey;
use super::fjall::{CacheSlot, FjallCellCache, FjallCellCacheError, Stripes};
use super::identity::{CollectionId, CollectionRef};
use super::marker::EventMarker;
use super::store::CellBackend;
use crate::timers::duration::CompactDuration;
use std::future::Future;
use std::time::Duration;
use tokio::time::sleep;
use tracing::warn;

/// Delay between attempts of a must-succeed repair delete ([`retry_delete`])
/// while fjall is transiently failing. Zero under test: the bounded-retry
/// tests assert completes-or-disables, never pacing.
#[cfg(not(test))]
const DELETE_RETRY_DELAY: Duration = Duration::from_millis(100);
#[cfg(test)]
const DELETE_RETRY_DELAY: Duration = Duration::ZERO;

/// Maximum cache removal attempts before cache disablement.
pub(crate) const DELETE_RETRY_BUDGET: usize = 5;

/// A shared cache over a durable store for one partition assignment.
#[derive(Clone)]
pub struct Cached<L> {
    pub(super) slot: CacheSlot,
    pub(super) stripes: Stripes,
    pub(super) lower: L,
    metrics: CellMetrics,
}

impl<L> Cached<L> {
    /// Constructs a cache for committed projections over `lower`.
    #[must_use]
    pub fn new<S: Into<CacheSlot>>(slot: S, lower: L) -> Self {
        Self {
            slot: slot.into(),
            stripes: Stripes::default(),
            lower,
            metrics: CellMetrics::default(),
        }
    }

    /// Enable concurrent query fills before the first operation.
    pub(crate) fn with_queries(mut self) -> Self {
        self.stripes = Stripes::enabled();
        self
    }

    /// Replaces the metric instruments for a test-local meter.
    #[cfg(test)]
    pub(crate) fn with_metrics(mut self, metrics: CellMetrics) -> Self {
        self.metrics = metrics;
        self
    }

    /// The absolute expiry stamped on a cell's current fjall entry (`None` if
    /// absent) — the co-expiry-anchor property asserts this equals the modeled
    /// durable death after every mutation.
    #[cfg(test)]
    pub(crate) async fn stored_expiry(
        &self,
        collection: &CollectionId,
        cell: &CellKey,
    ) -> Result<Option<u64>, FjallCellCacheError> {
        match self.slot.attached() {
            Some(fjall) => fjall.stored_expiry(collection, cell).await,
            None => Ok(None),
        }
    }
}

/// Disables stale cache entries if a promote stops before publication
/// completes.
struct PromoteCacheGuard<'a>(Option<&'a FjallCellCache>);

impl PromoteCacheGuard<'_> {
    fn complete(mut self) {
        self.0.take();
    }
}

impl Drop for PromoteCacheGuard<'_> {
    fn drop(&mut self) {
        if let Some(cache) = self.0 {
            cache.disable();
        }
    }
}

impl<L: CellBackend> CellBackend for Cached<L> {
    type Error = L::Error;
}

/// The absolute fjall expiry (millis; `0` = never) for a cell whose durable row
/// was (or is about to be) written at `stamped_at` with `remaining` whole
/// seconds of TTL. A `None` TTL means the durable row never expires, so the
/// entry never does either.
///
/// Cassandra anchors a row's death on the **coordinator wall clock at
/// whole-second resolution** and ignores the write timestamp for TTL. We floor
/// `stamped_at` DOWN to the same second resolution so the mirrored fjall stamp
/// sheds the 0–999 ms sub-second remainder that would otherwise
/// deterministically overhang the row (rounding to *nearest* would round up
/// half the time and still overhang by ≤500 ms). Flooring is the safe direction
/// — an early fjall expiry falls through and self-heals. Two residuals remain,
/// bounded and accepted. Cross-node clock skew (the coordinator's wall clock
/// differs from this node's) no client-side arithmetic can remove; a *forward*
/// skew or step only shortens the fjall life, so it too falls through and
/// self-heals. A **backward** local clock step after publication is the one
/// direction the fall-through does not cover: the entry never reads as expired,
/// so it stays a hit past the durable row's death for the size of the step,
/// until the next write-through or marker eviction heals it — bounded by the
/// NTP step magnitude. A monotonic-clock floor would remove it; it is not
/// applied here.
pub(super) fn expiry_at(stamped_at: u64, remaining: Option<CompactDuration>) -> u64 {
    match remaining {
        Some(remaining) => {
            let anchor = stamped_at - stamped_at % 1_000;
            anchor.saturating_add(u64::from(remaining.seconds()).saturating_mul(1_000))
        }
        None => 0,
    }
}

/// Removes cache entries that a Staged payload can change.
///
/// A failed removal disables the cache.
async fn evict_marker_cache_entries(
    fjall: &FjallCellCache,
    collection: &CollectionId,
    marker: &EventMarker,
) {
    retry_delete(fjall, "marker staged", || {
        fjall.delete_batch(collection, marker.staged().iter().map(CellKey::as_ref))
    })
    .await;
    for clear in marker.clears() {
        retry_delete(fjall, "marker section", || {
            fjall.delete_section(collection, clear.section(), [])
        })
        .await;
    }
}

/// Publishes each touched cell's `projection` after a successful
/// `lower.write` (establish-then-publish) in **one** atomic fjall batch
/// ([`FjallCellCache::put_batch`]). `stamped_at` is a clock reading taken
/// **before** the lower write; [`expiry_at`] floors it to match
/// Cassandra's TTL resolution. The
/// collection's write TTL is the full TTL (the value was just written).
/// `project` computes each cell's committed projection from its batch
/// entry.
///
/// A failed cache update removes all old entries for these cells. The
/// durable value has moved, so an old entry would serve the pre-write
/// value.
async fn publish_written<T>(
    fjall: &FjallCellCache,
    collection: &CollectionRef,
    cells: &[(CellKey, T)],
    stamped_at: u64,
    project: impl Fn(&T) -> Committed,
) {
    // A failed section delete can disable the cache during a direct write.
    // Check here because an admitted read can still complete its fill.
    if fjall.is_disabled() {
        return;
    }
    let expiry = expiry_at(stamped_at, collection.ttl());
    // Project each touched cell and publish the cells in one batch. A reader
    // never sees part of a multi-cell update. The batch makes one
    // blocking-thread call, not N. The input streams into `put_batch` with no
    // intermediate collect.
    let projected = cells
        .iter()
        .map(|(cell, value)| (cell.as_ref(), project(value), expiry));
    if let Err(error) = fjall
        .put_batch::<Values>(collection.id(), projected, None)
        .await
    {
        warn_skip("publish", &error);
        retry_delete(fjall, "publish repair", || {
            fjall.delete_batch(collection.id(), cells.iter().map(|(cell, _)| cell.as_ref()))
        })
        .await;
    }
}

/// Runs a must-succeed repair delete: up to [`DELETE_RETRY_BUDGET`] attempts
/// with [`DELETE_RETRY_DELAY`] between them, warning per failure; on
/// exhaustion it **disables the cache** and returns. It never fails upward
/// and never stalls settlement. Every failure class ends here, because a
/// disabled cache sends all reads to durable storage.
///
/// A dropped settle or admission future abandons the retry. This is safe. The
/// drop happens at assignment revocation, which removes the keyspace and every
/// stale entry. Otherwise an idempotent admission repeats the repair.
/// [`Cached::write_resolved`] deletes the written cells before the write, so a
/// write that a drop or a failure stops leaves them cold, not stale.
async fn retry_delete<F, Fut>(fjall: &FjallCellCache, op: &str, mut delete: F)
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<(), FjallCellCacheError>>,
{
    for attempt in 1..=DELETE_RETRY_BUDGET {
        match delete().await {
            Ok(()) => return,
            Err(error) => {
                warn!(error = %error, attempt, "committed-value cache {op} delete failed");
                if attempt < DELETE_RETRY_BUDGET {
                    sleep(DELETE_RETRY_DELAY).await;
                }
            }
        }
    }
    fjall.disable();
}

/// Logs a degraded fjall cache operation (the cache is a hint; correctness
/// rests on the lower store).
pub(super) fn warn_skip(op: &str, error: &FjallCellCacheError) {
    warn!(error = %error, "committed-value cache {op} failed; degrading");
}
