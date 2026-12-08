//! Checkpoints: the stage and the promote of keyed state inside a handler
//! call.

use super::SessionInner;
use super::sealed::{MessageMarker, Promoted};
use super::stage::{abort_stages, committed_touched, stage_event};
use crate::error::RetryAlert;
use crate::state::StateBackend;
use crate::state::access::StateAccessError;
use crate::state::dirty::TouchedCollectionNames;
use crate::state::identity::CollectionId;
use crate::state::marker::{EventEvidence, RunList, StageId};
use crate::state::retry::{Step, StepOutcome, retry_step};
use std::panic::resume_unwind;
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

/// What a checkpoint wrote.
pub(super) enum Checkpointed {
    /// The collections buffered nothing, so the checkpoint wrote nothing.
    Empty,
    /// The collections buffered only `ReadUncommitted` changes, which the
    /// stage wrote as resolved values. No promote ran.
    Direct,
    /// A promote wrote the Committed row of a new stage and its cells.
    Promoted(Promoted),
}

/// Stages the collections `names` under a new stage id, promotes the stage
/// at once, and then drains them from both layers of the buffer.
///
/// Each checkpoint owns its stage result: it never fills the session's stage
/// slot, and it promotes its stage before it returns. The Committed row
/// names `head` and `run`, the messages that the checkpoint completes, and
/// never the current event: the stage's event is [`StageId::event`]. The
/// caller holds the session gate across the whole call, so no keyed-state
/// change comes between the flush, the stage, and the promote. The drain
/// runs only after the promote, so a failed checkpoint keeps the buffer, and
/// the end of the attempt stages the same changes again.
///
/// # Errors
///
/// The store's rejection of the stage, after a restore of the touched
/// collections. `Terminated` when shutdown stops the stage or the promote.
pub(super) async fn checkpoint<B: StateBackend, L: Send + Sync>(
    inner: &SessionInner<B, L>,
    names: TouchedCollectionNames,
    head: Option<MessageMarker>,
    run: RunList,
) -> Result<Checkpointed, StateAccessError> {
    if names.is_empty() {
        return Ok(Checkpointed::Empty);
    }
    let stage = StageId::new();
    let evidence = EventEvidence {
        stage,
        touched: committed_touched(&inner.registry, names.clone()),
        evidence_ttl: inner.dedup_ttl,
        dedup: head.map(MessageMarker::into_uuid),
        run,
    };
    let alert = RetryAlert::default();
    let shutdown = || inner.termination.is_shutdown();
    let stage_event = || stage_event(inner, stage.event(), &evidence, &names);
    let checkpointed = match retry_step(&alert, shutdown, STAGE, stage_event).await {
        StepOutcome::Done(None) => Checkpointed::Direct,
        StepOutcome::Done(Some(staged)) => match staged.promote(&alert, shutdown).await {
            Some(promoted) => Checkpointed::Promoted(promoted),
            None => return Err(StateAccessError::Terminated),
        },
        StepOutcome::Skip(error) => {
            let lower = inner.overlay.lower();
            let touched = &evidence.touched;
            abort_stages(
                lower,
                &inner.registry,
                &inner.state_key,
                touched,
                &alert,
                &shutdown,
            )
            .await;
            return Err(error);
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
    Ok(checkpointed)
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
