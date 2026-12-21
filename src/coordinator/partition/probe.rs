//! The probe of the joins of a partition, for tests.

use super::Coordinator;
use crate::producer::transaction::Factory;
use crate::state::tests::support::Hold;
use tokio::sync::watch;

/// Counts the members that joined a batch, and can park a member after its
/// join.
#[derive(Default)]
pub(super) struct Probe {
    /// The count of the prepares that joined a batch.
    placed: watch::Sender<usize>,
    /// Parks a member after it joined a batch and before it reads the send.
    /// The batch can then release the member before the member reads it.
    parked: Hold,
}

impl Probe {
    /// Counts a member that joined a batch, and parks it while the gate is
    /// armed.
    pub(super) async fn joined(&self) {
        self.placed.send_modify(|placed| *placed += 1);
        self.parked.park().await;
    }
}

impl<F: Factory, O, S> Coordinator<F, O, S> {
    /// Waits until `members` prepares joined a batch. Returns `false` if the
    /// count can no longer change.
    pub(crate) async fn placed(&self, members: usize) -> bool {
        let mut placed = self.inner.probe.placed.subscribe();
        placed.wait_for(|placed| *placed >= members).await.is_ok()
    }

    /// The gate that parks a member after it joined a batch.
    pub(crate) fn parked(&self) -> &Hold {
        &self.inner.probe.parked
    }
}
