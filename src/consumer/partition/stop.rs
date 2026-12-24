//! The stop of a partition whose transactional batch cannot finish.

use std::fmt::Display;
use std::sync::atomic::{AtomicBool, Ordering};

use tokio::sync::Notify;
use tracing::error;

use crate::{Partition, Topic};

/// The stop of one partition assignment. A recovery that fails sets it. It
/// fails when it cannot finish the pending transactional batch of an earlier
/// owner, and when the coordinator stopped the partition after a batch of
/// this assignment gave up. The poll loop replaces the manager and the
/// new manager recovers the pending batch before admission.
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
    pub(crate) fn is_set(&self) -> bool {
        self.set.load(Ordering::Acquire)
    }

    /// Stops the partition after the recovery failure `error`. Only the first
    /// stop logs.
    pub(super) fn set(&self, error: &impl Display) {
        if self.signal() {
            error!(
                topic = %self.topic,
                partition = self.partition,
                "Prosody will restart the partition and recover its pending batch. {error:#}"
            );
        }
    }

    /// Only the first failure needs to wake the stream.
    pub(crate) fn signal(&self) -> bool {
        if self.set.swap(true, Ordering::AcqRel) {
            return false;
        }
        self.notify.notify_one();
        true
    }

    /// Only the event stream waits. A failure before its first poll leaves
    /// a permit for it.
    pub(crate) async fn wait(&self) {
        self.notify.notified().await;
    }
}
