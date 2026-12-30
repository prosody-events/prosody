//! Dispatches share the stripe from admission through settlement.
//! Query misses can share a fill until a dispatch queues for the stripe.

use futures::FutureExt;
use parking_lot::Mutex;
use std::pin::pin;
use std::sync::{Arc, Weak};
use tokio::sync::{OwnedRwLockWriteGuard, RwLock, RwLockReadGuard, RwLockWriteGuard, TryLockError};

#[derive(Default)]
pub(crate) struct Stripe {
    lock: Arc<RwLock<()>>,
    fills: Mutex<Weak<OwnedRwLockWriteGuard<()>>>,
}

impl Stripe {
    pub(crate) async fn read(&self) -> RwLockReadGuard<'_, ()> {
        let mut read = pin!(self.lock.read());
        if let Some(guard) = read.as_mut().now_or_never() {
            return guard;
        }
        // Queue first. Once the active fills end, no new fill can pass us.
        *self.fills.lock() = Weak::new();
        read.await
    }

    pub(crate) fn try_write(&self) -> Result<RwLockWriteGuard<'_, ()>, TryLockError> {
        self.lock.try_write()
    }

    pub(super) fn fill(&self) -> Result<Arc<OwnedRwLockWriteGuard<()>>, TryLockError> {
        let mut current = self.fills.lock();
        if let Some(guard) = current.upgrade() {
            return Ok(guard);
        }
        let guard = Arc::new(self.lock.clone().try_write_owned()?);
        *current = Arc::downgrade(&guard);
        Ok(guard)
    }
}

#[cfg(test)]
#[quickcheck_macros::quickcheck]
fn only_overlapping_misses_share_the_stripe(trace: Vec<bool>) {
    let stripe = Stripe::default();
    let mut active = Vec::new();
    for start in trace.into_iter().chain([true]) {
        if start {
            let guard = stripe.fill();
            assert!(guard.is_ok());
            active.push(guard);
        } else {
            active.pop();
        }
        assert_eq!(stripe.try_write().is_ok(), active.is_empty());
        assert_eq!(stripe.lock.try_read().is_ok(), active.is_empty());
    }

    let mut dispatch = pin!(stripe.read());
    assert!(dispatch.as_mut().now_or_never().is_none());
    assert!(stripe.fill().is_err());
    drop(active);
    let guard = dispatch.now_or_never();
    assert!(guard.is_some());
    assert!(stripe.fill().is_err());
    drop(guard);
    assert!(stripe.fill().is_ok());
}
