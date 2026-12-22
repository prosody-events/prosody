//! The probe of the joins of a partition, for tests.

use super::Coordinator;
use crate::batch::Sends;
use crate::producer::transaction::{Factory, Transactions};
use crate::state::tests::support::Hold;
use crate::timers::datetime::CompactDateTime;
use parking_lot::Mutex;
use std::sync::{Arc, Weak};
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
    /// Signals that all runs are ready for the decision writer.
    pub(super) ready: watch::Sender<usize>,
    /// The time for the recovery window. Use the system clock by default.
    pub(super) clock: Mutex<Option<CompactDateTime>>,
    /// The sends of the last member to join, without ownership.
    sends: Mutex<Weak<Sends>>,
}

impl Probe {
    /// Counts a member that joined a batch, and parks it while the gate is
    /// armed.
    pub(super) async fn joined(&self, sends: &Arc<Sends>) {
        *self.sends.lock() = Arc::downgrade(sends);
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

    /// Waits until the specified number of batches requested the writer.
    pub(crate) async fn ready(&self, batches: usize) -> bool {
        let mut ready = self.inner.probe.ready.subscribe();
        ready.wait_for(|ready| *ready >= batches).await.is_ok()
    }

    /// Set the clock for the recovery window of this partition.
    pub(crate) fn set_time(&self, now: CompactDateTime) {
        *self.inner.probe.clock.lock() = Some(now);
    }

    /// The transactional producers of the client.
    pub(crate) fn transactions(&self) -> &Arc<Transactions<F>> {
        &self.inner.transactions
    }

    /// Observe the lifetime of the last member's sends, even after a rejoin.
    pub(crate) fn last_sends(&self) -> Weak<Sends> {
        self.inner.probe.sends.lock().clone()
    }

    /// The gate that parks a member after it joined a batch.
    pub(crate) fn parked(&self) -> &Hold {
        &self.inner.probe.parked
    }
}
