//! The ownership of one assigned partition, for its transactional sends.

use super::ShutdownPhase;
use crate::producer::transaction::Ownership;
use tokio::sync::watch;

/// The ownership of an assigned partition. The client owns the partition
/// until its shutdown starts to drain it. A revoke and a client shutdown both
/// drain the partition.
#[derive(Clone, Debug)]
pub(crate) struct Assignment {
    phase: watch::Receiver<ShutdownPhase>,
}

impl Assignment {
    /// The ownership of the partition whose shutdown phase `phase` reports.
    pub(crate) fn new(phase: watch::Receiver<ShutdownPhase>) -> Self {
        Self { phase }
    }
}

impl Ownership for Assignment {
    fn owned(&self) -> bool {
        *self.phase.borrow() < ShutdownPhase::Draining
    }

    /// Also completes when the partition task drops its shutdown sender.
    async fn revoked(&self) {
        let mut phase = self.phase.clone();
        drop(
            phase
                .wait_for(|phase| *phase >= ShutdownPhase::Draining)
                .await,
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use color_eyre::eyre::{Result, ensure, eyre};
    use futures::FutureExt;
    use std::time::Duration;
    use tokio::time::timeout;

    /// Ownership ends at the first phase that drains, and at a dropped
    /// sender. The phases before it keep the partition owned.
    #[tokio::test]
    async fn ownership_ends_when_the_partition_drains() -> Result<()> {
        for last in [ShutdownPhase::Draining, ShutdownPhase::Terminating] {
            let (sender, phase) = watch::channel(ShutdownPhase::Running);
            let assignment = Assignment::new(phase);
            ensure!(assignment.owned(), "a running partition is not owned");
            ensure!(
                assignment.revoked().now_or_never().is_none(),
                "a running partition is revoked"
            );
            sender.send_replace(last);
            ensure!(!assignment.owned(), "a {last:?} partition is owned");
            timeout(Duration::from_secs(5), assignment.revoked())
                .await
                .map_err(|_| eyre!("a {last:?} partition is not revoked"))?;
        }

        let (sender, phase) = watch::channel(ShutdownPhase::Running);
        let assignment = Assignment::new(phase);
        drop(sender);
        timeout(Duration::from_secs(5), assignment.revoked())
            .await
            .map_err(|_| eyre!("a partition without a sender is not revoked"))?;
        Ok(())
    }
}
