//! The stage result of an attempt, and its restore.

use super::{Clean, Persisted, Promoted, Restored, StagedCollection};
use crate::Key;
use crate::coordinator::Transactional;
use crate::error::RetryAlert;
use crate::state::access::StateAccessError;
use crate::state::backend::AdmissionChecks;
use crate::state::fanout::CollectionBudget;
use crate::state::marker::{LaterIds, StageId};
use crate::state::registry::CollectionDefRegistry;
use crate::state::session::SessionInner;
use crate::state::session::stage::{abort_collections, abort_stages, resolve_collections};
use crate::state::store::CellStore;
use crate::state::{StateBackend, StateKey, StateName, StateType};
use std::sync::Arc;
use tracing::warn;

/// The result of one attempt's stage.
///
/// Prosody promotes or restores every stage result once, or leaves it to
/// admission. A result that a panic or a dropped dispatch discards keeps the
/// admission proof. So does a checkpoint stage that stops when its event ends.
/// That is safe only because both exits end the partition task, and the next
/// owner starts with an empty check set.
///
/// The session holds at most one result at a time. Only the attempt stage at
/// the end of an attempt fills the slot, and it checks first that the slot is
/// empty. Settle, the attempt reset, and an abandon each take the result out.
#[must_use]
pub enum StageResult<S: CellStore, K: AdmissionChecks> {
    /// The attempt buffered no `ReadCommitted` change, so its state is
    /// durable with no promote.
    Clean(Clean),
    /// The stage wrote provisional cells and a Staged row for each collection.
    Staged(Staged<S, K>),
    /// The store rejected the stage. The touched collections need a restore
    /// before the source commits.
    Rejected(Rejection<S>),
    /// Shutdown stopped the stage. Admission resolves its residue.
    Abandoned,
}

/// The status of keyed state at the end of an attempt. See
/// [`StageResult::status`].
#[must_use]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StageStatus {
    /// The attempt staged its changes, or had none.
    Ready,
    /// The store rejected the stage.
    Rejected,
    /// Shutdown stopped the stage.
    Abandoned,
}

/// One attempt's staged collections. Only a stage creates this value.
#[must_use]
pub struct Staged<S: CellStore, K: AdmissionChecks> {
    pub(in crate::state::session) store: S,
    pub(in crate::state::session) budget: CollectionBudget,
    // `Vec`, not `SmallVec`: four inline entries make `Staged` 408 bytes, and
    // clippy's `large_enum_variant` then fires on `StageResult`. A boxed
    // variant would allocate once per staged event, as the `Vec` does. The
    // fold at the build site sizes the `Vec` once.
    pub(in crate::state::session) collections: Vec<StagedCollection>,
    pub(in crate::state::session) checks: K,
    pub(in crate::state::session) key: Key,
    /// The later ids of the stage, for the [`Promoted`] proof.
    pub(in crate::state::session) later: LaterIds,
}

/// The touched collections of a stage that the store rejected, with the
/// store's error. Its fields are private, so only [`Self::restore`] gives the
/// error, and only after a restore that finished.
#[must_use]
pub struct Rejection<S: CellStore> {
    store: S,
    budget: CollectionBudget,
    registry: Arc<CollectionDefRegistry>,
    key: StateKey,
    touched: Arc<[(StateType, StateName)]>,
    error: StateAccessError,
}

impl<S: CellStore, K: AdmissionChecks> StageResult<S, K> {
    /// The status of this result at the end of an attempt.
    pub(crate) fn status(&self) -> StageStatus {
        match self {
            Self::Clean(_) | Self::Staged(_) => StageStatus::Ready,
            Self::Rejected(_) => StageStatus::Rejected,
            Self::Abandoned => StageStatus::Abandoned,
        }
    }

    /// Leaves the stage to admission. A staged attempt removes its admission
    /// proof, so admission resolves the residue before the next event for the
    /// key. A failed stage removed the proof already.
    pub(crate) async fn abandon(self) {
        if let Self::Staged(staged) = self {
            unmark(&staged.checks, &staged.key).await;
        }
    }
}

impl<S: CellStore> Rejection<S> {
    /// The store's rejection `error` of a stage of `session` that touched
    /// the collections `touched`.
    pub(in crate::state::session) fn new<B: StateBackend<Cell = S>, L>(
        session: &SessionInner<B, L>,
        touched: Arc<[(StateType, StateName)]>,
        error: StateAccessError,
    ) -> Self {
        Self {
            store: session.overlay.lower().clone(),
            budget: session.transactional.budget(),
            registry: Arc::clone(&session.registry),
            key: session.state_key.clone(),
            touched,
            error,
        }
    }

    /// Restores the touched collections. Returns the store's rejection when
    /// the restore finished, and `None` when shutdown stopped it. Admission
    /// then resolves the residue.
    pub(crate) async fn restore(
        self,
        alert: &RetryAlert,
        shutdown: impl Fn() -> bool + Sync,
    ) -> Option<StateAccessError> {
        let Self {
            store,
            budget,
            registry,
            key,
            touched,
            error,
        } = self;
        abort_stages(&store, &registry, &key, &touched, &budget, alert, &shutdown)
            .await
            .then_some(error)
    }
}

impl<S: CellStore, K: AdmissionChecks> Staged<S, K> {
    /// All collections of this attempt carry the same stage.
    pub(crate) fn id(&self) -> Option<StageId> {
        self.collections.first().map(|c| c.stage.marker().stage())
    }

    /// Commits every staged collection. Promote writes only framework evidence
    /// and the cells that the stage wrote, so it repeats each failure until
    /// the store accepts it. Returns a [`Persisted`] value. Returns `None` when
    /// shutdown stopped the promote, after it removes the admission proof.
    #[must_use]
    pub(crate) async fn promote(
        self,
        alert: &RetryAlert,
        shutdown: impl Fn() -> bool + Sync,
    ) -> Option<Persisted> {
        if resolve_collections(
            &self.store,
            &self.collections,
            &self.budget,
            alert,
            &shutdown,
        )
        .await
        {
            return Some(Persisted::Promoted(Promoted(self.later)));
        }
        unmark(&self.checks, &self.key).await;
        None
    }
}

/// Restores the committed state of each collection that an attempt's stage
/// touched. An attempt that never staged left no stage result, so it has
/// nothing to restore. Returns `None` when shutdown stopped the restore or the
/// stage. Admission then resolves the residue.
///
/// A [`Restored`] value does not show that no residue exists. A failed stage
/// write can still arrive after the restore. Such a write carries a stage id
/// that no `Committed` row certifies.
#[must_use]
pub(crate) async fn restore<S: CellStore, K: AdmissionChecks>(
    stage: Option<StageResult<S, K>>,
    alert: &RetryAlert,
    shutdown: impl Fn() -> bool + Sync,
) -> Option<Restored> {
    let complete = match stage {
        None | Some(StageResult::Clean(_)) => true,
        Some(StageResult::Staged(staged)) => {
            let complete = abort_collections(
                &staged.store,
                &staged.budget,
                &staged.collections,
                alert,
                &shutdown,
            )
            .await;
            unmark(&staged.checks, &staged.key).await;
            complete
        }
        Some(StageResult::Rejected(rejection)) => {
            rejection.restore(alert, &shutdown).await.is_some()
        }
        Some(StageResult::Abandoned) => false,
    };
    complete.then_some(Restored(()))
}

/// Removes the admission proof of the key. A failed removal still disables
/// the proof, so this function only logs.
pub(in crate::state::session) async fn unmark<K: AdmissionChecks>(checks: &K, key: &Key) {
    if let Err(error) = checks.unmark(key).await {
        warn!(
            %error,
            key = %key,
            "Prosody cannot remove the admission proof of the key. Admission still runs before \
             the next event for the key. No action is needed unless this repeats for many keys."
        );
    }
}
