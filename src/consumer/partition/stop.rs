//! The stop of a partition whose transactional batch cannot finish.

use std::fmt::Display;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, Ordering};

use tokio::sync::Notify;
use tracing::error;

use crate::{Partition, Topic};

/// The stop of one partition assignment. A recovery that fails sets it. It
/// fails when it cannot finish the pending transactional batch of an earlier
/// owner, and when the coordinator stopped the partition after a batch of
/// this assignment gave up. The partition then processes no events until its
/// next assignment, and the batch stays for the next owner. Its heartbeat
/// never beats again, so the stall detection reports it.
///
/// **Invariant:** a set stop stays set. Each dispatch reads it before its
/// admission, so no event admits after the stop. The partition loop takes no
/// event after it.
pub(crate) struct Stop {
    topic: Topic,
    partition: Partition,
    set: AtomicBool,
    notify: Notify,
}

impl Stop {
    /// The stop of `partition` of `topic`. It is not set.
    pub(crate) fn new(topic: Topic, partition: Partition) -> Self {
        Self {
            topic,
            partition,
            set: AtomicBool::new(false),
            notify: Notify::new(),
        }
    }

    /// Whether the partition stopped.
    pub(super) fn is_set(&self) -> bool {
        self.set.load(Ordering::Acquire)
    }

    /// Stops the partition after the recovery failure `error`. Only the first
    /// stop logs.
    pub(super) fn set(&self, error: &impl Display) {
        if !self.set.swap(true, Ordering::AcqRel) {
            error!(
                topic = %self.topic,
                partition = self.partition,
                "Prosody stops the partition: {error:#}. The partition processes no more events \
                 in this assignment. The stall detection reports it, and the next owner finishes \
                 a pending transactional batch. If the next owner stops too, inspect the batch."
            );
        }
        self.notify.notify_waiters();
    }

    /// Waits until the partition stops.
    pub(super) async fn wait(&self) {
        let mut notified = pin!(self.notify.notified());
        notified.as_mut().enable();
        if !self.is_set() {
            notified.await;
        }
    }
}
