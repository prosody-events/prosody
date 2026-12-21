//! The first two steps of a publish: the decision and the promotions. A
//! final success and a whole context commit both run them.

use super::{Completes, SessionStage, Transactional, Undecided};
use crate::error::RetryAlert;
use crate::state::session::StageResult;
use crate::state::session::sealed::{MarkerIdentity, Persisted, StateLifecycle, restore};

/// A decided batch whose stage every promotion finished. Only
/// [`decide_and_promote`] makes it, and only [`Transactional::commit`] takes
/// it. So Kafka commits a batch only after its decision and its promotions.
pub struct Publishable<D>(D);

/// A publish that did not reach the Kafka commit.
pub(crate) enum Unpublished {
    /// No decision write started. The transaction aborted, and the stage
    /// restored. Admission resolves the stage if the restore stopped.
    Restored,
    /// The decision write started, and a later step failed or stopped.
    /// Recovery owns the batch.
    Stopped,
}

#[cfg(test)]
impl<D> Publishable<D> {
    /// The decided batch, for the commit of the coordinator.
    pub(super) fn into_decided(self) -> D {
        self.0
    }
}

/// Saves the decision of `prepared`, the open transaction of `session`, and
/// then promotes `stage`. `completes` names the calls that the decision
/// completes.
///
/// Returns the batch that can commit, with the proof of its promotions. The
/// caller records the dedup ids of the batch with that proof.
pub(crate) async fn decide_and_promote<T, L>(
    transactional: &T,
    session: &L,
    prepared: T::Prepared,
    stage: SessionStage<L>,
    completes: Completes<'_>,
    alert: &RetryAlert,
    shutdown: impl Fn() -> bool + Copy + Send + Sync,
) -> Result<(Publishable<T::Decided>, Persisted), Unpublished>
where
    T: Transactional,
    L: StateLifecycle + MarkerIdentity,
{
    let decided = match transactional
        .decide(prepared, session, &stage, completes)
        .await
    {
        Ok(decided) => decided,
        Err(Undecided::Aborted) => {
            // An incomplete restore leaves the residue to admission.
            let _ = restore(Some(stage), alert, shutdown).await;
            return Err(Unpublished::Restored);
        }
        Err(Undecided::Lost) => return Err(Unpublished::Stopped),
    };

    let persisted = match stage {
        StageResult::Staged(staged) => staged.promote(alert, shutdown).await,
        StageResult::Clean(clean) => Some(Persisted::Clean(clean)),
        StageResult::Rejected(_) | StageResult::Abandoned => None,
    };
    persisted
        .map(|persisted| (Publishable(decided), persisted))
        .ok_or(Unpublished::Stopped)
}
