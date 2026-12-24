//! The release of idle producers.

use super::capacity::Capacity;
use super::member::{Factory, Members};
use deadpool::managed::Pool;
use std::sync::Arc;
use std::time::Duration;
use tokio::task::spawn_blocking;
use tokio::time::{Instant, MissedTickBehavior, interval_at};
use tokio_util::sync::CancellationToken;
use tracing::warn;

/// The time between two scans of a pool.
const SCAN: Duration = Duration::from_secs(60);

/// Scans `pool` once each minute until `stop` fires, then closes it.
///
/// Each scan keeps an idle slot only if [`Slot::active`](super::member::Slot)
/// holds for it. So it removes empty slots and producers idle for five
/// minutes. It compares under the pool lock, and drops the removed producers
/// on a blocking thread, because a producer can block while it drops. A
/// removed producer counts against the pool size until it has closed. The
/// next scan starts only after the drop.
///
/// At the stop, it removes every idle producer and closes the pool and
/// `capacity`. A producer that returns later drops on its blocking thread.
pub(super) async fn release<F: Factory>(
    pool: Pool<Members<F>>,
    capacity: Arc<Capacity>,
    stop: CancellationToken,
) {
    let mut scans = interval_at(Instant::now() + SCAN, SCAN);
    scans.set_missed_tick_behavior(MissedTickBehavior::Delay);
    while stop.run_until_cancelled(scans.tick()).await.is_some() {
        let now = Instant::now();
        let removed = pool.retain(|slot, _| slot.active(now)).removed;
        if let Err(error) = spawn_blocking(move || drop(removed)).await {
            warn!(%error, "an idle transactional producer failed to close");
        }
    }

    capacity.close();
    let closed = spawn_blocking(move || {
        let removed = pool.retain(|_, _| false).removed;
        pool.close();
        drop(removed);
    });
    if let Err(error) = closed.await {
        warn!(%error, "the transactional producers failed to close");
    }
}
