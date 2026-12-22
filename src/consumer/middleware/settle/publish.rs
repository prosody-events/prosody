//! The settlement of a final success whose held sends wait in an open Kafka
//! transaction.

use super::sources::{Recorded, Sources, record};
use crate::consumer::middleware::defer::timer::store::Prepared as TimerChange;
use crate::coordinator::{Completes, Transactional, Unpublished, decide_and_promote};
use crate::error::RetryAlert;
use crate::state::session::StageResult;
use crate::state::session::sealed::{MarkerIdentity, Persisted, StateLifecycle};
use futures::future::join;

/// The open transaction of a session's partition.
pub(super) type Prepared<L> = <<L as StateLifecycle>::Transactional as Transactional>::Prepared;

/// Publishes `prepared`, the transaction of the final success of `lifecycle`,
/// whose stage result is `stage`, in the order of [`crate::coordinator`].
///
/// Returns the dedup proof after the batch retires. The caller can then
/// commit offsets and release the guards. If a step stops after the
/// decision, recovery owns the batch.
pub(super) async fn publish<L, O, E>(
    lifecycle: &L,
    prepared: Prepared<L>,
    stage: StageResult<L::Cell, L::Checks>,
    sources: &mut impl Sources<O, E>,
    timer: Option<TimerChange>,
    alert: &RetryAlert,
    shutdown: impl Fn() -> bool + Copy + Send + Sync,
) -> Result<Recorded, Unpublished>
where
    L: StateLifecycle + MarkerIdentity,
{
    let transactional = lifecycle.transactional();
    let completes = Completes::Attempt(timer.as_ref().and_then(|timer| timer.rejoin_until));
    let decided = decide_and_promote(
        transactional,
        lifecycle,
        prepared,
        stage,
        completes,
        alert,
        shutdown,
    );
    let (publishable, persisted) = decided.await?;

    // Every promotion finished, so the commit can start. The dedup records of
    // a promoted stage run beside it. A clean stage records in offset order
    // after Kafka succeeds.
    let commit = transactional.commit(publishable);
    let (committed, recorded) = if matches!(persisted, Persisted::Promoted(_)) {
        join(commit, record(lifecycle, &persisted, alert, shutdown)).await
    } else {
        let committed = commit.await.ok_or(Unpublished::Stopped)?;
        (
            Some(committed),
            record(lifecycle, &persisted, alert, shutdown).await,
        )
    };
    let (Some(committed), Some(recorded)) = (committed, recorded) else {
        return Err(Unpublished::Stopped);
    };

    if let Some(change) = timer
        && !sources.finish_timer(change).await
    {
        return Err(Unpublished::Stopped);
    }
    // A timer with no reload or state change has no other replay protection.
    // Drop the committed member on shutdown so recovery keeps its decision.
    if !sources.retire_timer(&recorded).await {
        return Err(Unpublished::Stopped);
    }
    transactional
        .retire(committed, &recorded)
        .await
        .then_some(recorded)
        .ok_or(Unpublished::Stopped)
}
