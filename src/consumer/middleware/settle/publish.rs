//! The settlement of a final success whose held sends wait in an open Kafka
//! transaction.

use super::sources::{Recorded, record};
use crate::coordinator::{Completes, Transactional, Unpublished, decide_and_promote};
use crate::error::RetryAlert;
use crate::state::session::StageResult;
use crate::state::session::sealed::{MarkerIdentity, Persisted, StateLifecycle};
use futures::future::join;
use tracing::error;

/// The committed batch of a session's partition.
pub(super) type Committed<L> = <<L as StateLifecycle>::Transactional as Transactional>::Committed;

/// The open transaction of a session's partition.
pub(super) type Prepared<L> = <<L as StateLifecycle>::Transactional as Transactional>::Prepared;

/// Publishes `prepared`, the transaction of the final success of `lifecycle`,
/// whose stage result is `stage`, in the order of [`crate::coordinator`].
///
/// Returns the proof that the dedup ids recorded together with the committed
/// batch. The caller retires the batch and then commits the sources.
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
    let completes = Completes::Attempt;
    let decided = decide_and_promote(
        transactional,
        lifecycle,
        prepared,
        stage,
        completes,
        alert,
        shutdown,
    );
    let (decided, persisted) = match decided.await {
        Ok(decided) => decided,
        Err(Unpublished::Restored) => return Err(Unpublished::Restored),
        Err(Unpublished::Stopped) => return Err(stopped()),
    };

    // Every promotion finished, so the commit can start. The dedup records of
    // a promoted stage run beside it. A clean stage records in offset order
    // after Kafka succeeds.
    let commit = transactional.commit(decided, &persisted);
    let (committed, recorded) = if matches!(persisted, Persisted::Promoted(_)) {
        join(commit, record(lifecycle, &persisted, alert, shutdown)).await
    } else {
        let committed = commit.await.ok_or_else(stopped)?;
        (
            Some(committed),
            record(lifecycle, &persisted, alert, shutdown).await,
        )
    };
    committed
        .zip(recorded)
        .map(|(committed, recorded)| (recorded, committed))
        .ok_or_else(stopped)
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
