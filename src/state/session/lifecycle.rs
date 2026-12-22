//! The settlement lifecycle and message-marker identity of a session.

use super::KeyedStateSession;
use super::checkpoint::{Extent, checkpoint};
use super::sealed::{
    Checkpoint, Clean, MarkerIdentity, MessageMarker, OpPermit, Reload, StageResult, StageStatus,
    StateLifecycle, restore,
};
use super::stage::{new_evidence, stage};
use crate::batch::{AttemptGate, AttemptView, CallScope, HandleScope};
use crate::consumer::middleware::deduplication::DeduplicationStore;
use crate::consumer::middleware::{DispatchProof, MarkerWrite};
use crate::error::{ClassifyError, ErrorCategory, RetryAlert};
use crate::producer::transaction::{Origin, Transaction};
use crate::record::timer_source;
use crate::state::access::StateAccessError;
use crate::state::identity::CollectionId;
use crate::state::marker::LaterIds;
use crate::state::retry::Step;
use crate::state::{EventRef, StateBackend, StateKey};
use tracing::{error, warn};
use uuid::Uuid;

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

    async fn close_state(&self) -> OpPermit<'_> {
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
        self.inner.attempt_gate.close_state(&permit);
        permit
    }

    async fn stage_attempt(&self, run: LaterIds) -> StageStatus {
        let permit = self.close_state().await;
        let inner = &*self.inner;
        if self.attempt_view().blocked() {
            return store(self, StageResult::Abandoned);
        }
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
            return store(self, StageResult::Clean(Clean(run)));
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

    async fn prepare_sends(&self) -> Result<(), StateAccessError> {
        let gate = &self.inner.attempt_gate;
        let Some((_, key, event)) = gate.publisher.get() else {
            return Ok(());
        };
        let origin = self
            .inner
            .stage
            .lock()
            .as_ref()
            .ok_or(StateAccessError::Terminated)?
            .origin(key, self.message_marker(), Some(*event))?;
        offer(gate, origin).await
    }

    async fn wait_for_commit(&self) {
        drop(self.permit().await);
    }

    async fn checkpoint(&self) -> Result<Checkpoint<'_>, StateAccessError> {
        let access = self.attempt_view().lock_accesses().await;
        let permit = self.mutate_permit().await?;
        let emptied = self.attempt_view().flush(access, &permit).await?;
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

    async fn reset(&self, _proof: DispatchProof) {
        // One session-gate permit spans the restore, the discard, and the
        // reset of the attempt gate. See [`StateLifecycle::reset`].
        let permit = self.inner.gate.lock().await;
        // An incomplete restore needs no other action: the restore removed
        // the admission proof, so admission resolves the residue.
        let _ = restore(self.take_stage(&permit), &RetryAlert::default(), || {
            self.inner.termination.is_shutdown()
        })
        .await;
        self.discard_dirty(&permit);
        self.inner.attempt_gate.reset(&permit);
    }

    async fn next_call(&self) {
        let _permit = self.permit().await;
        let (dirty, state_key) = (self.inner.overlay.dirty(), &self.inner.state_key);
        for (state_type, name) in dirty.call().touched_collections(&state_key.key) {
            dirty.merge_call_layer(&CollectionId::new(state_key.clone(), state_type, name));
        }
    }

    async fn discard_call(&self) {
        let _permit = self.permit().await;
        let key = &self.inner.state_key.key;
        self.inner.overlay.dirty().discard_call(key);
    }

    fn in_middleware(&self, proof: DispatchProof) -> Self {
        Self {
            inner: self.inner.clone(),
            scope: self.inner.attempt_gate.middleware_scope(proof),
        }
    }

    fn in_call(self, call: CallScope) -> Self {
        Self {
            scope: HandleScope::Call(call),
            ..self
        }
    }
}

impl<B, L> MarkerIdentity for KeyedStateSession<B, L>
where
    B: StateBackend,
{
    fn set_reload(&self, reload: Reload) {
        *self.inner.reload.lock() = Some(reload);
    }

    fn message_marker(&self) -> Option<MessageMarker> {
        match (self.inner.event, *self.inner.reload.lock()) {
            (EventRef::Message { dedup_id }, _) => Some(MessageMarker::new(dedup_id)),
            (EventRef::Timer(_), Some(Reload::Message(marker))) => Some(marker),
            (EventRef::Timer(_), Some(Reload::Timer(_)) | None) => None,
        }
    }

    fn send_source(&self) -> Uuid {
        let timer = match (self.inner.event, *self.inner.reload.lock()) {
            (EventRef::Message { dedup_id }, _) => return dedup_id,
            (EventRef::Timer(_), Some(Reload::Message(marker))) => return marker.into_uuid(),
            (EventRef::Timer(_), Some(Reload::Timer(timer))) | (EventRef::Timer(timer), None) => {
                timer
            }
        };
        let StateKey { segment_id, key } = &self.inner.state_key;
        timer_source(*segment_id, key, timer)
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

/// A permanent refusal belongs to this attempt. A lost worker leaves the source
/// for its next owner.
pub(super) async fn offer(gate: &AttemptGate, origin: Origin) -> Result<(), StateAccessError> {
    let Some((publisher, ..)) = gate.publisher.get() else {
        return Err(StateAccessError::Terminated);
    };
    let Some(Transaction::Held(records)) = gate.transaction.lock().replace(Transaction::Failed)
    else {
        return Err(StateAccessError::Terminated);
    };
    match publisher.offer(origin, records).await {
        Ok(vote) => {
            *gate.transaction.lock() = Some(Transaction::Prepared(vote));
            Ok(())
        }
        Err(error) => {
            if error.classify_error() == ErrorCategory::Permanent {
                *gate.transaction.lock() = Some(Transaction::Rejected);
            }
            Err(error)
        }
    }
}
