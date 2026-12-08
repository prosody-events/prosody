//! The settlement lifecycle and message-marker identity of a session.

use super::KeyedStateSession;
use super::checkpoint::{Checkpointed, checkpoint};
use super::sealed::{
    Checkpoint, Completed, MarkerIdentity, MessageMarker, OpPermit, Promoted, Rejection,
    StageResult, StageVote, StateLifecycle, restore,
};
use super::stage::{committed_touched, stage_event};
use crate::batch::Holds;
use crate::consumer::middleware::deduplication::DeduplicationStore;
use crate::consumer::middleware::{MarkerWrite, RepinProof};
use crate::error::RetryAlert;
use crate::state::access::StateAccessError;
use crate::state::identity::CollectionId;
use crate::state::marker::{EventEvidence, RunList, StageId};
use crate::state::retry::{Step, StepOutcome, retry_step};
use crate::state::{EventRef, StateBackend};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use tracing::{error, warn};

impl<B, L> StateLifecycle for KeyedStateSession<B, L>
where
    B: StateBackend,
    L: Clone + Send + Sync + 'static,
{
    type Cell = B::Cell;
    type Checks = B::Checks;

    async fn close_gate(&self) -> OpPermit<'_> {
        let event = self.inner.event;
        let key = &self.inner.state_key.key;
        self.inner
            .gate
            .close(|waited_s| {
                warn!(
                    event = ?event,
                    key = %key,
                    waited_s,
                    "Prosody waits on the state gate of this event. A state operation of the \
                     handler has not finished, or its future is held without a poll."
                );
            })
            .await
    }

    async fn seal(&self, run: RunList) -> StageVote {
        let permit = self.close_gate().await;
        let inner = &*self.inner;
        if let Some(earlier) = self.take_stage(&permit) {
            error!(
                event = ?inner.event,
                key = %inner.state_key.key,
                "Prosody tried to end one attempt two times. This is a defect. Prosody abandons \
                 the event, and admission resolves its staged changes before the next event for \
                 the key."
            );
            earlier.abandon().await;
            return store(self, StageResult::Abandoned);
        }

        let names = inner
            .overlay
            .dirty()
            .touched_collections(&inner.state_key.key);
        if names.is_empty() {
            return store(self, StageResult::Clean(Promoted(())));
        }
        let evidence = EventEvidence {
            stage: StageId::new(),
            touched: committed_touched(&inner.registry, names.clone()),
            evidence_ttl: inner.dedup_ttl,
            dedup: self.message_marker().map(MessageMarker::into_uuid),
            run,
        };
        let step = Step {
            action: "stage the changes of the event",
            key: None,
            collection: None,
            on_rejection: "The store rejected the changes. Prosody restores the touched \
                           collections and commits the event without its changes.",
        };
        let outcome = retry_step(
            &RetryAlert::default(),
            || inner.termination.is_shutdown(),
            step,
            || stage_event(inner, inner.event, &evidence, &names),
        )
        .await;
        if let StepOutcome::Done(_) = outcome {
            inner.overlay.dirty().clear_event(&inner.state_key.key);
        }
        store(
            self,
            match outcome {
                StepOutcome::Done(Some(staged)) => StageResult::Staged(staged),
                StepOutcome::Done(None) => StageResult::Clean(Promoted(())),
                StepOutcome::Skip(_) => StageResult::Rejected(Rejection {
                    store: inner.overlay.lower().clone(),
                    registry: Arc::clone(&inner.registry),
                    key: inner.state_key.clone(),
                    touched: evidence.touched,
                }),
                StepOutcome::Abandon => StageResult::Abandoned,
            },
        )
    }

    fn holds(&self) -> Holds<'_> {
        self.inner.hold.holds(self.pinned)
    }

    async fn checkpoint(&self) -> Result<Checkpoint<'_>, StateAccessError> {
        let permit = self.mutate_permit().await?;
        self.holds().commit(&permit).await?;
        let inner = &*self.inner;
        let completed = inner.hold.run().completed();
        let head = completed.as_ref().and(self.message_marker());
        let names = inner
            .overlay
            .dirty()
            .touched_collections(&inner.state_key.key);
        let run = completed.clone().unwrap_or_default();
        let completed = match (completed, checkpoint(inner, names, head, run).await?) {
            (None, _) => Completed::Nothing,
            (Some(later), Checkpointed::Promoted(promoted)) => Completed::Promoted(promoted, later),
            (Some(later), Checkpointed::Empty | Checkpointed::Direct) => Completed::Clean(later),
        };
        Ok(Checkpoint {
            _permit: permit,
            completed,
        })
    }

    fn take_stage(&self, _permit: &OpPermit<'_>) -> Option<StageResult<B::Cell, B::Checks>> {
        self.inner.stage.lock().take()
    }

    async fn record_marker(
        &self,
        marker: MessageMarker,
        _proof: MarkerWrite,
    ) -> Result<(), StateAccessError> {
        self.inner
            .dedup
            .insert(marker.into_uuid())
            .await
            .map_err(|e| StateAccessError::store(&e))
    }

    fn discard_dirty(&self) {
        // Sync, because `Drop` paths cannot await. Only the `Drop` of
        // `EventStateScope` calls it without a gate permit.
        self.inner
            .overlay
            .dirty()
            .clear_event(&self.inner.state_key.key);
    }

    fn terminate(&self) {
        self.inner.terminated.store(true, Ordering::Relaxed);
    }

    async fn reset(&self, proof: RepinProof) {
        // ONE gate hold spans restore, discard, and bump. Separate steps would
        // let a stale queued write acquire the gate after the clear, buffer
        // under the old epoch, and survive into attempt N+1. Holding the gate
        // here also waits out any in-flight session op (the no-un-polled-op
        // contract still applies), so the discard sees a quiescent dirty range.
        let permit = self.inner.gate.open(&proof).await;
        // An incomplete restore needs no other action: the restore removed
        // the admission proof, so admission resolves the residue.
        let _ = restore(self.take_stage(&permit), &RetryAlert::default(), || {
            self.inner.termination.is_shutdown()
        })
        .await;
        self.discard_dirty();
        self.bump_epoch();
    }

    async fn next_call(&self, _proof: RepinProof) {
        let permit = self.permit().await;
        let (dirty, state_key) = (self.inner.overlay.dirty(), &self.inner.state_key);
        for (state_type, name) in dirty.call().touched_collections(&state_key.key) {
            dirty.fold(&CollectionId::new(state_key.clone(), state_type, name));
        }
        self.bump_epoch();
        self.inner
            .hold
            .holds(self.current_epoch())
            .next_call(&permit);
    }

    fn repin(&self, _proof: RepinProof) -> Self {
        Self {
            inner: self.inner.clone(),
            pinned: self.current_epoch(),
        }
    }
}

impl<B, L> MarkerIdentity for KeyedStateSession<B, L>
where
    B: StateBackend,
{
    fn set_reload_marker(&self, marker: MessageMarker) {
        *self.inner.reload_marker.lock() = Some(marker);
    }

    fn message_marker(&self) -> Option<MessageMarker> {
        match self.inner.event {
            EventRef::Message { dedup_id } => Some(MessageMarker::new(dedup_id)),
            EventRef::Timer(_) => *self.inner.reload_marker.lock(),
        }
    }
}

/// Stores the stage result of `session`'s attempt and returns its vote.
fn store<B: StateBackend, L>(
    session: &KeyedStateSession<B, L>,
    result: StageResult<B::Cell, B::Checks>,
) -> StageVote {
    let vote = result.vote();
    *session.inner.stage.lock() = Some(result);
    vote
}
