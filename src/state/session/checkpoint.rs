//! Checkpoints: the stage and the promote of keyed state inside a handler
//! call.

use super::SessionInner;
use super::sealed::{MessageMarker, OpPermit, Promoted, unmark};
use super::stage::{abort_stages, new_evidence, stage_event};
use crate::error::RetryAlert;
use crate::state::StateBackend;
use crate::state::access::StateAccessError;
use crate::state::dirty::TouchedCollectionNames;
use crate::state::identity::CollectionId;
use crate::state::marker::RunList;
use crate::state::retry::{Step, StepOutcome, retry_step};
use std::panic::resume_unwind;
use std::sync::atomic::Ordering;
use tokio::spawn;
use tracing::Instrument;

/// The stage step of a checkpoint.
const STAGE: Step<'static> = Step {
    action: "stage the changes of a checkpoint",
    key: None,
    collection: None,
    on_rejection: "The store rejected the changes. Prosody restores the touched collections and \
                   returns the error to the handler.",
};

/// Stages the collections `names` under a new stage id, promotes the stage
/// at once, and then drains them from both layers of the buffer. Returns the
/// promote, or `None` when no promote ran.
///
/// Each checkpoint owns its stage result: it never fills the session's stage
/// slot, and it promotes its stage before it returns. The stage's event is
/// [`StageId::event`], and `head` and `run` come from
/// [`RunGate::completed`]. The permit witnesses the session gate, so no
/// keyed-state change comes between the flush, the stage, and the promote.
/// The drain runs only after the promote, so a failed checkpoint keeps the
/// buffer, and the end of the attempt stages the same changes again.
///
/// # Errors
///
/// The store's rejection of the stage, after a restore of the touched
/// collections. `Terminated` when shutdown or the end of the event stops a
/// step.
///
/// [`StageId::event`]: crate::state::marker::StageId::event
/// [`RunGate::completed`]: crate::batch::RunGate::completed
pub(super) async fn checkpoint<B: StateBackend, L: Send + Sync>(
    inner: &SessionInner<B, L>,
    _permit: &OpPermit<'_>,
    names: TouchedCollectionNames,
    head: Option<MessageMarker>,
    run: RunList,
) -> Result<Option<Promoted>, StateAccessError> {
    if names.is_empty() {
        return Ok(None);
    }
    let evidence = new_evidence(inner, &names, head, run);
    let alert = RetryAlert::default();
    let shutdown = || inner.termination.is_shutdown();
    let outcome = retry_step(&alert, shutdown, STAGE, || {
        stage_event(inner, evidence.stage.event(), &evidence, &names)
    })
    .await;
    let promoted = match outcome {
        // The scope of a dropped event discards the buffer without the gate,
        // so a stage after its terminate can miss changes. Promote and record
        // nothing, and leave the stage to admission.
        StepOutcome::Done(staged) if inner.terminated.load(Ordering::Acquire) => {
            if let Some(staged) = staged {
                unmark(&staged.checks, &staged.key).await;
            }
            return Err(StateAccessError::Terminated);
        }
        StepOutcome::Done(None) => None,
        StepOutcome::Done(Some(staged)) => Some(
            staged
                .promote(&alert, shutdown)
                .await
                .ok_or(StateAccessError::Terminated)?,
        ),
        StepOutcome::Skip(error) => {
            let restored = abort_stages(
                inner.overlay.lower(),
                &inner.registry,
                &inner.state_key,
                &evidence.touched,
                &alert,
                &shutdown,
            )
            .await;
            return Err(if restored {
                error
            } else {
                StateAccessError::Terminated
            });
        }
        StepOutcome::Abandon => return Err(StateAccessError::Terminated),
    };

    let dirty = inner.overlay.dirty();
    for (state_type, name) in names {
        dirty.remove_collection(&CollectionId::new(
            inner.state_key.clone(),
            state_type,
            name,
        ));
    }
    Ok(promoted)
}

/// Runs the steps of a checkpoint on their own task, and waits for them.
///
/// A dropped checkpoint cancels only this wait: its steps run to their end.
/// The steps hold the session gate, so every later operation of the session,
/// and the end of the attempt, waits for them. A panic of the steps resumes
/// here.
///
/// # Errors
///
/// The error of the steps, or `Terminated` when the runtime shuts down first.
pub(crate) async fn run_to_end<T, F>(steps: F) -> Result<T, StateAccessError>
where
    T: Send + 'static,
    F: Future<Output = Result<T, StateAccessError>> + Send + 'static,
{
    match spawn(steps.in_current_span()).await {
        Ok(result) => result,
        Err(error) => match error.try_into_panic() {
            Ok(panic) => resume_unwind(panic),
            Err(_) => Err(StateAccessError::Terminated),
        },
    }
}
