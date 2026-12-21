//! The stop of a partition that needs recovery.

use std::fmt::Display;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, Ordering};

use tokio::sync::Notify;
use tracing::error;

use crate::{Partition, Topic};

/// Stop a partition assignment when a transaction or a deferred timer needs
/// recovery. The partition processes no more events until reassignment.
/// Its heartbeat stops, so the stall detector reports it.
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

    /// Stop the partition once. Log only the first error.
    pub(super) fn set(&self, error: &impl Display) {
        if !self.set.swap(true, Ordering::AcqRel) {
            error!(
                topic = %self.topic,
                partition = self.partition,
                error = %error,
                "Prosody stops the partition until reassignment. If the next owner also stops, \
                 inspect the recovery error."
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
