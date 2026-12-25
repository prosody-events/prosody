//! The lifecycle of one partition assignment.

use super::ShutdownPhase;
use crate::producer::transaction::Ownership;
use std::future::Future;
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::{Instant, sleep_until};
use tokio_util::task::TaskTracker;
use tracing::debug;

/// The part of the shutdown timeout, in fifths, that passes before the cancel
/// signal.
const GRACE_FIFTHS: u32 = 4;

/// One assignment of a partition to this client. Clones share it.
///
/// A revoke, a client shutdown and a batch that cannot finish all end the
/// assignment in the same way: [`Ownership::relinquish`] starts the drain, and
/// [`Self::wind_down`] then runs the later phases on one clock.
///
/// **Invariant:** the phase only advances, so an ended assignment never admits
/// an event again. Every wait of the partition observes this one phase.
#[derive(Clone, Debug, Default)]
pub struct Assignment {
    phase: watch::Sender<ShutdownPhase>,
    /// The writes of the segment row, which can outlive the partition task.
    writes: TaskTracker,
}

impl Assignment {
    /// A receiver of the phase of the assignment.
    pub(crate) fn subscribe(&self) -> watch::Receiver<ShutdownPhase> {
        self.phase.subscribe()
    }

    /// Waits until no write of the segment row runs, then terminates. Call it
    /// after the assignment ended: no write starts then, and one that runs
    /// ends with its store call.
    pub(super) async fn finish(&self) {
        self.writes.close();
        self.writes.wait().await;
        self.advance(ShutdownPhase::Terminating);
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
    pub(super) fn advance(&self, phase: ShutdownPhase) -> bool {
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

    fn relinquish(&self) -> bool {
        self.advance(ShutdownPhase::Draining)
    }

    fn track<W: Future + Send>(&self, write: W) -> impl Future<Output = W::Output> + Send {
        self.writes.track_future(write)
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
