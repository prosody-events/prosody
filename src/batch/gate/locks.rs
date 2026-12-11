//! The access locks of the row of one attempt.
//!
//! Every path takes the locks in one order: the access locks of a batch
//! first, then the session gate. An async access holds the access lock of
//! its slot, and its closure can take the session gate. A commit therefore
//! takes every access lock of the attempt before it takes the session gate.
//! Its serve releases them once it has taken the current objects. The end of
//! the attempt holds them while it takes the current objects.

use crate::batch::set::MAX_DEFINITIONS;
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Mutex, OwnedMutexGuard};
use tokio::time::timeout;
use tracing::warn;

/// The interval of the warning while a wait for an access lock lasts.
const WAIT_WARN_INTERVAL: Duration = Duration::from_secs(10);

/// The access lock of one slot, and the name of its batch.
type NamedLock = (Arc<Mutex<()>>, Arc<str>);

/// The access lock of each definition's slot in the row of an open attempt,
/// by definition bit.
#[derive(Clone, Default)]
pub struct AccessLocks([Option<NamedLock>; MAX_DEFINITIONS]);

/// Every access lock of the row of an attempt, held. While it lives, no async
/// access of the attempt runs, so each current object is in its slot. Only
/// [`AccessLocks::lock`] makes it.
#[must_use]
#[derive(Default)]
pub struct Accesses([Option<OwnedMutexGuard<()>>; MAX_DEFINITIONS]);

impl AccessLocks {
    /// Records `lock`, the access lock of the slot of definition `bit` of the
    /// batch `name`.
    pub(crate) fn set(&mut self, bit: u8, lock: &Arc<Mutex<()>>, name: &Arc<str>) {
        if let Some(entry) = self.0.get_mut(usize::from(bit)) {
            *entry = Some((Arc::clone(lock), Arc::clone(name)));
        }
    }

    /// Takes every lock. It waits for one busy lock at a time, and holds no
    /// other lock while it waits. It keeps the lock that it waited for, and
    /// tries the others. When another one is busy, it releases all of them
    /// and waits for that one. It therefore cannot wait in a cycle with a
    /// closure that nests the accesses of two batches.
    pub(crate) async fn lock(&self) -> Accesses {
        let mut waited = None;
        loop {
            let mut held = Accesses::default();
            if let Some(bit) = waited {
                held.0[bit] = self.wait(bit).await;
            }
            let mut busy = None;
            for (bit, (slot, entry)) in held.0.iter_mut().zip(&self.0).enumerate() {
                let (Some((lock, _)), None) = (entry, &slot) else {
                    continue;
                };
                let Ok(guard) = Arc::clone(lock).try_lock_owned() else {
                    busy = Some(bit);
                    break;
                };
                *slot = Some(guard);
            }
            let Some(bit) = busy else {
                return held;
            };
            drop(held);
            waited = Some(bit);
        }
    }

    /// Takes the lock of definition `bit`. Logs at warn each
    /// [`WAIT_WARN_INTERVAL`] while an access of its batch holds it.
    async fn wait(&self, bit: usize) -> Option<OwnedMutexGuard<()>> {
        let (lock, name) = self.0.get(bit)?.as_ref()?;
        let mut waited = Duration::ZERO;
        let mut locked = pin!(Arc::clone(lock).lock_owned());
        loop {
            if let Ok(guard) = timeout(WAIT_WARN_INTERVAL, locked.as_mut()).await {
                return Some(guard);
            }
            waited += WAIT_WARN_INTERVAL;
            warn!(
                batch = &**name,
                waited_seconds = i64::try_from(waited.as_secs()).unwrap_or(i64::MAX),
                "A commit or the end of an attempt waits for a batch access that still runs. The \
                 key makes no progress until the access ends. End each access before the handler \
                 returns, and do not keep an access future that no task polls."
            );
        }
    }
}
