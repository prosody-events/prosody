//! Checkpoints: the stage and the promote of keyed state inside a handler
//! call.

use super::lifecycle::offer;
use super::sealed::MessageMarker;
use super::sealed::{Clean, Persisted, StageResult, StateLifecycle, restore};
use super::stage::{new_evidence, stage};
use super::{SessionInner, StageStatus};
use crate::batch::AttemptGate;
use crate::batch::{EarlierCalls, Emptied, FlushError, holds_object};
use crate::error::{ClassifyError, ErrorCategory, RetryAlert};
use crate::producer::transaction::Transaction;
use crate::state::StateBackend;
use crate::state::access::StateAccessError;
use crate::state::backend::AdmissionChecks;
use crate::state::dirty::TouchedCollectionNames;
use crate::state::identity::CollectionId;
use crate::state::retry::Step;
use crate::state::store::CellStore;
use std::panic::resume_unwind;
use tokio::{select, spawn};
use tracing::Instrument;

/// The stage step of a checkpoint.
const STAGE: Step<'static> = Step {
    action: "stage the changes of a checkpoint",
    key: None,
    collection: None,
    on_rejection: "The store rejected the changes. Prosody restores the touched collections and \
                   returns the error to the handler.",
};

/// The collections that a checkpoint commits.
pub(super) enum Extent {
    /// Every collection that the attempt changed. The checkpoint completes
    /// the earlier messages of a run.
    Whole,
    /// One collection. The checkpoint completes no message, because the
    /// other collections of the earlier messages can hold changes.
    Collection(CollectionId),
}

/// Stages the collections of `extent` under a new stage id, promotes the
/// stage at once, and then drains them from both layers of the buffer.
/// Returns the messages that the checkpoint completed, and a `Persisted`
/// value.
///
/// Each checkpoint owns its stage result: it never fills the session's stage
/// slot, and it promotes its stage before it returns. The stage's event is
/// [`StageId::event`], and its markers name the messages that the
/// checkpoint completes. The `Emptied` value borrows the permit of its flush,
/// so no keyed-state change comes between the flush, the stage, and the
/// promote.
/// The drain runs only after the promote, so a failed checkpoint keeps the
/// buffer, and the end of the attempt stages the same changes again.
///
/// # Errors
///
/// The store's rejection of the stage, after a restore of the touched
/// collections. `Terminated` when shutdown stops a step.
///
/// [`StageId::event`]: crate::state::marker::StageId::event
pub(super) async fn checkpoint<B: StateBackend, L: Send + Sync>(
    inner: &SessionInner<B, L>,
    emptied: Emptied<'_>,
    extent: Extent,
) -> Result<Option<(Persisted, EarlierCalls)>, StateAccessError> {
    let dirty = inner.overlay.dirty();
    let (names, returned) = match extent {
        Extent::Whole => (
            dirty.touched_collections(&inner.state_key.key),
            emptied.returned,
        ),
        Extent::Collection(id) => (
            TouchedCollectionNames::from_iter([(id.state_type(), id.name().clone())]),
            None,
        ),
    };
    let (head, run) = returned.as_ref().map(EarlierCalls::evidence).unzip();
    let run = run.unwrap_or_default();
    if names.is_empty() {
        let clean = StageResult::<B::Cell, B::Checks>::Clean(Clean(run.clone()));
        commit_sends(&clean, &inner.attempt_gate, head).await?;
        return Ok(returned.map(|returned| (Persisted::Clean(Clean(run)), returned)));
    }
    let evidence = new_evidence(inner, &names, head, run);
    let event = evidence.stage.event();
    let alert = RetryAlert::default();
    let shutdown = || inner.termination.is_shutdown();
    let staged = stage(inner, event, &names, evidence, STAGE, &alert).await;
    if let Err(error) = commit_sends(&staged, &inner.attempt_gate, head).await {
        if error.classify_error() == ErrorCategory::Permanent {
            if restore(Some(staged), &alert, shutdown).await.is_none() {
                return Err(StateAccessError::Terminated);
            }
        } else {
            staged.abandon().await;
        }
        return Err(error);
    }
    let persisted = match staged {
        StageResult::Clean(clean) => Persisted::Clean(clean),
        StageResult::Staged(staged) => staged
            .promote(&alert, shutdown)
            .await
            .ok_or(StateAccessError::Terminated)?,
        StageResult::Rejected(rejection) => {
            let error = rejection.restore(&alert, shutdown).await;
            return Err(error.unwrap_or(StateAccessError::Terminated));
        }
        StageResult::Abandoned => return Err(StateAccessError::Terminated),
    };

    for (state_type, name) in names {
        dirty.remove_collection(&CollectionId::new(
            inner.state_key.clone(),
            state_type,
            name,
        ));
    }
    Ok(returned.map(|returned| (persisted, returned)))
}

/// Runs the steps of a checkpoint of `session` on their own task, and waits
/// for them.
///
/// A dropped checkpoint cancels only this wait: its steps run to their end,
/// or until the event of `session` ends. The steps hold the session gate, so
/// every later operation of the session, and the end of the attempt, waits
/// for them. A terminated event drops the steps at their next await, so only
/// a statement that the store already received can finish after the event. A
/// panic of the steps resumes here.
///
/// A checkpoint inside a batch access closure fails at once. Its flush would
/// wait for that closure. The check runs on the caller's task, before the
/// steps wait for the session gate.
///
/// # Errors
///
/// The error of the steps, or `Terminated` when the event or the runtime
/// ends first. [`FlushError::Reentered`] inside a batch access closure.
pub(crate) async fn run_to_end<S, T, F>(session: &S, steps: F) -> Result<T, StateAccessError>
where
    S: StateLifecycle,
    T: Send + 'static,
    F: Future<Output = Result<T, StateAccessError>> + Send + 'static,
{
    if holds_object() {
        return Err(FlushError::Reentered.into());
    }
    let session = session.clone();
    let steps = async move {
        select! {
            biased;
            () = session.ended() => Err(StateAccessError::Terminated),
            result = steps => result,
        }
    };
    match spawn(steps.in_current_span()).await {
        Ok(result) => result,
        Err(error) => match error.try_into_panic() {
            Ok(panic) => resume_unwind(panic),
            Err(_) => Err(StateAccessError::Terminated),
        },
    }
}

async fn commit_sends<S: CellStore, K: AdmissionChecks>(
    stage: &StageResult<S, K>,
    gate: &AttemptGate,
    head: Option<MessageMarker>,
) -> Result<(), StateAccessError> {
    let Some((_, key, _)) = gate.publisher.get() else {
        return Ok(());
    };
    {
        let mut pending = gate.transaction.lock();
        if pending.is_none() {
            return Ok(());
        }
        if stage.status() != StageStatus::Ready {
            *pending = Some(if stage.status() == StageStatus::Rejected {
                Transaction::Rejected
            } else {
                Transaction::Failed
            });
            return Ok(());
        }
    }
    offer(gate, stage.origin(key, head, None)?).await?;
    gate.confirm().await
}
