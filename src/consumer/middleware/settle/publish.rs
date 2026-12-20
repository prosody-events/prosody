//! The settlement of a final success whose held sends wait in an open Kafka
//! transaction.

use super::sources::{Recorded, record};
use crate::coordinator::Transactional;
use crate::error::RetryAlert;
use crate::state::session::StageResult;
use crate::state::session::sealed::{MarkerIdentity, Persisted, StateLifecycle, restore};
use futures::future::join;
use tracing::error;

/// The committed batch of a session's partition.
pub(super) type Committed<L> = <<L as StateLifecycle>::Transactional as Transactional>::Committed;

/// The open transaction of a session's partition.
pub(super) type Prepared<L> = <<L as StateLifecycle>::Transactional as Transactional>::Prepared;

/// A publish that did not reach the Kafka commit.
pub(super) enum Unpublished {
    /// No decision write started. The transaction aborted, and the stage
    /// restored. Admission resolves the stage if the restore stopped.
    Restored,
    /// The decision write started, and a later step failed or stopped.
    /// Recovery owns the batch.
    Stopped,
}

/// Publishes `prepared`, the transaction of the final success of `lifecycle`,
/// whose stage result is `stage`, in the order of [`crate::coordinator`].
///
/// Returns the proof that the dedup ids recorded together with the committed
/// batch. The caller commits the sources and then retires the batch.
pub(super) async fn publish<L>(
    lifecycle: &L,
    prepared: Prepared<L>,
    stage: StageResult<L::Cell, L::Checks>,
    alert: &RetryAlert,
    shutdown: impl Fn() -> bool + Copy + Send + Sync,
) -> Result<(Recorded, Committed<L>), Unpublished>
where
    L: StateLifecycle + MarkerIdentity,
{
    let transactional = lifecycle.transactional();
    let (decided, stage) = match transactional.decide(prepared, lifecycle, stage).await {
        Ok(decided) => decided,
        Err(Some(stage)) => {
            // An incomplete restore leaves the residue to admission.
            let _ = restore(Some(stage), alert, shutdown).await;
            return Err(Unpublished::Restored);
        }
        Err(None) => return Err(stopped()),
    };

    let persisted = match stage {
        StageResult::Staged(staged) => staged.promote(alert, shutdown).await,
        StageResult::Clean(clean) => Some(Persisted::Clean(clean)),
        StageResult::Rejected(_) | StageResult::Abandoned => None,
    };
    let Some(persisted) = persisted else {
        return Err(stopped());
    };

    // Every promotion finished, so the commit can start. The dedup records of
    // a promoted stage run beside it. A clean stage records in offset order
    // after Kafka succeeds.
    let (committed, recorded) = if matches!(persisted, Persisted::Promoted(_)) {
        join(
            transactional.commit(decided),
            record(lifecycle, persisted, alert, shutdown),
        )
        .await
    } else {
        let committed = transactional.commit(decided).await.ok_or_else(stopped)?;
        (
            Some(committed),
            record(lifecycle, persisted, alert, shutdown).await,
        )
    };
    committed
        .zip(recorded)
        .map(|(committed, recorded)| (recorded, committed))
        .ok_or_else(stopped)
}

/// Aborts `prepared`, if any, and waits for the abort.
pub(super) async fn abort_prepared<L: StateLifecycle>(
    lifecycle: &L,
    prepared: Option<Prepared<L>>,
) {
    if let Some(prepared) = prepared {
        lifecycle.transactional().abort(prepared).await;
    }
}

/// Logs a decided batch that did not publish, and returns
/// [`Unpublished::Stopped`].
fn stopped() -> Unpublished {
    error!(
        "A decided transactional batch did not publish. Prosody abandons its events and publishes \
         no other transactional batch on the partition. Recovery finishes the batch when the \
         partition is reassigned."
    );
    Unpublished::Stopped
}
