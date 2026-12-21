//! The destination check of the broker.

use super::Broker;
use crate::Topic;
use crate::coordinator::DestinationError;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::watch;

/// The destination checks that the broker answered.
#[derive(Default)]
pub(super) struct Verify {
    /// While set, each check fails.
    failing: AtomicBool,
    /// Counts each check, so a test can wait for one.
    checks: watch::Sender<usize>,
}

impl Verify {
    /// Counts one check of `topic`, and fails it while checks fail.
    pub(super) fn check(&self, topic: Topic) -> Result<(), DestinationError> {
        self.checks.send_modify(|checks| *checks += 1);
        if self.failing.load(Ordering::SeqCst) {
            return Err(DestinationError::Bytes(topic));
        }
        Ok(())
    }
}

impl Broker {
    /// Makes each later destination check fail while `failing` is set.
    pub(in crate::tests::transactional) fn fail_checks(&self, failing: bool) {
        self.log.verify.failing.store(failing, Ordering::SeqCst);
    }

    /// The destination checks so far.
    pub(in crate::tests::transactional) fn checks(&self) -> watch::Receiver<usize> {
        self.log.verify.checks.subscribe()
    }
}
