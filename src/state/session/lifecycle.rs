//! The settlement lifecycle and message-marker identity of a session.

use super::KeyedStateSession;
use super::checkpoint::{Extent, checkpoint};
use super::sealed::{
    Checkpoint, Clean, MarkerIdentity, MessageMarker, OpPermit, StageResult, StageStatus,
    StateLifecycle, restore,
};
use super::stage::{new_evidence, stage};
use crate::batch::{AttemptView, CallScope};
use crate::consumer::middleware::deduplication::DeduplicationStore;
use crate::consumer::middleware::{MarkerWrite, RepinProof};
use crate::error::RetryAlert;
use crate::state::access::StateAccessError;
use crate::state::identity::CollectionId;
use crate::state::marker::LaterIds;
use crate::state::retry::Step;
use crate::state::{EventRef, StateBackend};
use tracing::{error, warn};

/// The step that stages the keyed state of an attempt.
const STAGE_ATTEMPT: Step<'static> = Step {
    action: "stage the changes of the event",
    key: None,
    collection: None,
    on_rejection: "The store rejected the changes. Prosody restores the touched collections and \
                   commits the event without its changes.",
};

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
        let permit = self
            .inner
            .gate
            .acquire(|waited_s| {
                warn!(
                    event = ?event,
                    key = %key,
                    waited_s,
                    "Prosody waits for the state gate of this event. A state call in the handler \
                     has not finished. The handler may hold the call without awaiting it. Make \
                     the handler await every state call."
                );
            })
            .await;
        self.inner.attempt_gate.close_state();
        permit
    }

    async fn stage_attempt(&self, run: LaterIds) -> StageStatus {
        let permit = self.close_gate().await;
        let inner = &*self.inner;
        if let Some(earlier) = self.take_stage(&permit) {
            error!(
                event = ?inner.event,
                key = %inner.state_key.key,
                "Prosody tried to end one attempt twice. This is a defect. Prosody abandons the \
                 event. Admission resolves its staged changes before the next event for the \
                 key. Report this defect."
            );
            earlier.abandon().await;
            return store(self, StageResult::Abandoned);
        }

        let names = inner
            .overlay
            .dirty()
            .touched_collections(&inner.state_key.key);
        if names.is_empty() {
            return store(self, StageResult::Clean(Clean(())));
        }
        let evidence = new_evidence(inner, &names, self.message_marker(), run);
        let result = stage(
            inner,
            inner.event,
            &names,
            evidence,
            STAGE_ATTEMPT,
            &RetryAlert::default(),
        )
        .await;
        if result.status() == StageStatus::Ready {
            self.discard_dirty(&permit);
        }
        store(self, result)
    }

    fn attempt_view(&self) -> AttemptView<'_> {
        self.inner.attempt_gate.attempt_view(self.scope)
    }

    async fn checkpoint(&self) -> Result<Checkpoint<'_>, StateAccessError> {
        let permit = self.mutate_permit().await?;
        let emptied = self.attempt_view().flush(&permit).await?;
        let completed = checkpoint(&self.inner, emptied, Extent::Whole).await?;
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

    fn discard_dirty(&self, _permit: &OpPermit<'_>) {
        self.inner
            .overlay
            .dirty()
            .clear_event(&self.inner.state_key.key);
    }

    fn terminate(&self) {
        self.inner.attempt_gate.end();
    }

    async fn ended(&self) {
        self.inner.attempt_gate.ended().await;
    }

    async fn reset(&self, _proof: RepinProof) {
        // One gate hold spans the restore, the discard, and the reopen.
        // Separate steps would let a stale queued write take the gate after
        // the clear. That write would then survive into the next attempt. The
        // hold also waits for each running session op, so the discard sees no
        // concurrent write. A handler must not hold a session op without
        // polling it.
        let permit = self.inner.gate.read().await;
        // An incomplete restore needs no other action: the restore removed
        // the admission proof, so admission resolves the residue.
        let _ = restore(self.take_stage(&permit), &RetryAlert::default(), || {
            self.inner.termination.is_shutdown()
        })
        .await;
        self.discard_dirty(&permit);
        self.inner.attempt_gate.reopen();
    }

    async fn next_call(&self) {
        let _permit = self.permit().await;
        let (dirty, state_key) = (self.inner.overlay.dirty(), &self.inner.state_key);
        for (state_type, name) in dirty.call().touched_collections(&state_key.key) {
            dirty.merge_call_layer(&CollectionId::new(state_key.clone(), state_type, name));
        }
    }

    fn repin(&self, _proof: RepinProof) -> Self {
        Self {
            inner: self.inner.clone(),
            scope: self.inner.attempt_gate.dispatch_scope(),
        }
    }

    fn in_call(&self, call: CallScope) -> Self {
        Self {
            inner: self.inner.clone(),
            scope: call.into(),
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

/// Stores the stage result of `session`'s attempt and returns its status.
fn store<B: StateBackend, L>(
    session: &KeyedStateSession<B, L>,
    result: StageResult<B::Cell, B::Checks>,
) -> StageStatus {
    let status = result.status();
    *session.inner.stage.lock() = Some(result);
    status
}
