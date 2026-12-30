//! The lifecycle of one partition assignment.

use super::ShutdownPhase;
use crate::error::Release;
use crate::peer::router::grpc::state::Owner;
use crate::producer::transaction::Ownership;
use crate::{Partition, Topic};
use educe::Educe;
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::{Instant, sleep_until};
use tokio_util::task::TaskTracker;
use tracing::{debug, warn};

/// The part of the shutdown timeout, in fifths, that passes before the cancel
/// signal.
const GRACE_FIFTHS: u32 = 4;

/// One assignment of a partition to this client. Clones share it.
///
/// A revoke, a client shutdown and a batch that cannot finish all end the
/// assignment in the same way: [`Self::release`] or [`Ownership::relinquish`]
/// starts the drain, and [`Self::wind_down`] then runs the later phases on one
/// clock. The two differ only in the cause that the logs report.
///
/// **Invariant:** the phase only advances, so an ended assignment never admits
/// an event again. Every wait of the partition observes this one phase.
#[derive(Clone, Educe, Default)]
#[educe(Debug)]
pub struct Assignment {
    #[educe(Debug(ignore))]
    pub(crate) reads: Arc<OnceLock<Arc<Owner>>>,
    phase: watch::Sender<ShutdownPhase>,
    /// The decision writes and the timer actor. They can outlive the partition
    /// task.
    tasks: TaskTracker,
    /// Why the assignment ended. The first cause stays, so a later revoke
    /// never replaces a failure that ended it. Such a failure is `None`.
    cause: Arc<OnceLock<Option<Release>>>,
    /// Whether [`Self::announce_release`] logged its warning.
    announced: Arc<AtomicBool>,
}

impl Assignment {
    /// Publish only after recovery. Finish the last route update before
    /// reassignment.
    pub(crate) fn serve_reads(&self) {
        if let Some(owner) = self.reads.get() {
            self.tasks.spawn(owner.clone().serve());
        }
    }

    /// A receiver of the phase of the assignment.
    pub(crate) fn subscribe(&self) -> watch::Receiver<ShutdownPhase> {
        self.phase.subscribe()
    }

    /// Starts the drain because of `release`. Nothing failed.
    pub(crate) fn release(&self, release: Release) {
        self.cause.get_or_init(|| Some(release));
        self.advance(ShutdownPhase::Draining);
    }

    /// Reports that this partition dropped an unfinished event. If a release
    /// ended the assignment, the first call logs one warning for all the
    /// dropped events. Returns the release. `None` means that the caller must
    /// log the event itself.
    pub(crate) fn announce_release(&self, topic: Topic, partition: Partition) -> Option<Release> {
        let release = self.released()?;
        if !self.announced.swap(true, Ordering::Relaxed) {
            match release {
                Release::Rebalance => warn!(
                    %topic,
                    partition,
                    "Kafka moved this partition to another consumer while messages or timers \
                     were in progress. This consumer dropped its unfinished work. The new owner \
                     processes those messages and timers again. No action is needed."
                ),
                Release::Shutdown => warn!(
                    %topic,
                    partition,
                    "This consumer shut down while messages or timers were in progress. It \
                     dropped its unfinished work. The next owner of this partition processes \
                     those messages and timers again. No action is needed."
                ),
            }
        }
        Some(release)
    }

    /// Terminates, and waits until each tracked task ended. The next
    /// assignment starts after it, so no tracked task issues a write then.
    pub(crate) async fn finish(&self) {
        self.advance(ShutdownPhase::Terminating);
        self.tasks.close();
        self.tasks.wait().await;
    }

    /// Waits for the drain, then cancels the handlers at four fifths of
    /// `timeout` and terminates the partition at `timeout`.
    pub(super) async fn wind_down(self, timeout: Duration) {
        self.revoked().await;
        let start = Instant::now();
        sleep_until(start + timeout * GRACE_FIFTHS / 5).await;
        self.advance(ShutdownPhase::Cancelling);
        sleep_until(start + timeout).await;
        self.advance(ShutdownPhase::Terminating);
    }

    /// Advances to `phase`. Returns `false` when the assignment already
    /// reached it.
    pub(crate) fn advance(&self, phase: ShutdownPhase) -> bool {
        let advanced = self.phase.send_if_modified(|current| {
            let later = *current < phase;
            if later {
                *current = phase;
            }
            later
        });
        if advanced {
            debug!(?phase, "shutdown phase transition");
        }
        advanced
    }
}

impl Ownership for Assignment {
    fn owned(&self) -> bool {
        *self.phase.borrow() < ShutdownPhase::Draining
    }

    async fn revoked(&self) {
        let mut phase = self.subscribe();
        drop(
            phase
                .wait_for(|phase| *phase >= ShutdownPhase::Draining)
                .await,
        );
    }

    fn released(&self) -> Option<Release> {
        self.cause.get().copied().flatten()
    }

    fn relinquish(&self) -> bool {
        self.cause.get_or_init(|| None);
        self.advance(ShutdownPhase::Draining)
    }

    fn track<W: Future + Send>(&self, work: W) -> impl Future<Output = W::Output> + Send + use<W> {
        self.tasks.track_future(work)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use color_eyre::eyre::{Result, ensure};
    use futures::FutureExt;
    use quickcheck_macros::quickcheck;
    use tokio::sync::oneshot;

    /// The assignment stays owned until its first advance, and no later
    /// request moves its phase back.
    #[quickcheck]
    fn an_assignment_only_advances(steps: Vec<u8>) -> Result<()> {
        let phases = [
            ShutdownPhase::Running,
            ShutdownPhase::Draining,
            ShutdownPhase::Cancelling,
            ShutdownPhase::Terminating,
        ];
        let assignment = Assignment::default();
        let mut reached = ShutdownPhase::Running;
        for step in steps {
            let next = phases[usize::from(step) % phases.len()];
            ensure!(assignment.advance(next) == (next > reached));
            reached = reached.max(next);
            ensure!(*assignment.subscribe().borrow() == reached);
            let owned = reached == ShutdownPhase::Running;
            ensure!(assignment.owned() == owned);
            ensure!(assignment.revoked().now_or_never().is_none() == owned);
        }
        Ok(())
    }

    /// A write of the segment row that a stop interrupts ends before the
    /// partition does. The next assignment then reads a row that no write of
    /// this one can still change.
    ///
    /// Falsify: finish without the wait for tracked writes.
    #[quickcheck]
    fn an_assignment_finishes_after_its_writes(writes: Vec<bool>) -> Result<()> {
        let assignment = Assignment::default();
        let mut running = Vec::with_capacity(writes.len());
        for cancelled in writes {
            let (release, released) = oneshot::channel::<()>();
            let mut write = Box::pin(assignment.track(released));
            ensure!(write.as_mut().now_or_never().is_none());
            if !cancelled {
                running.push((release, write));
            }
        }
        assignment.relinquish();
        let mut finish = Box::pin(assignment.finish());
        while let Some((release, write)) = running.pop() {
            ensure!(finish.as_mut().now_or_never().is_none());
            ensure!(release.send(()).is_ok());
            ensure!(write.now_or_never().is_some());
        }
        ensure!(finish.now_or_never().is_some());
        ensure!(*assignment.subscribe().borrow() == ShutdownPhase::Terminating);
        Ok(())
    }
}
