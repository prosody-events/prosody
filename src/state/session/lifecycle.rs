//! The settlement lifecycle and message-marker identity of a session.

use super::KeyedStateSession;
use super::checkpoint::{Extent, Publish, checkpoint, publish, refuse_after_recovery};
use super::sealed::DecisionRun;
use super::sealed::{
    Checkpoint, Clean, MarkerIdentity, MessageMarker, OpPermit, Reload, StageResult, StageStatus,
    StateLifecycle, restore,
};
use super::stage::{new_evidence, stage};
use crate::Key;
use crate::batch::{AttemptView, CallScope, CancelSignal, CommitKind, HandleScope, Sends};
use crate::cassandra::MAX_CASSANDRA_TTL_SECS;
use crate::consumer::middleware::deduplication::DeduplicationStore;
use crate::consumer::middleware::defer::timer::FinalTimer;
use crate::consumer::middleware::{DispatchProof, MarkerWrite};
use crate::consumer::startup::CLOCK_MARGIN;
use crate::coordinator::Completes;
use crate::coordinator::{Plan, Transactional};
use crate::decision::{Run, Source, Stage};
use crate::error::RetryAlert;
use crate::record::timer_source;
use crate::state::access::StateAccessError;
use crate::state::identity::CollectionId;
use crate::state::marker::LaterIds;
use crate::state::retry::Step;
use crate::state::{EventRef, StateBackend, StateKey};
use crate::timers::datetime::CompactDateTime;
use crate::timers::duration::CompactDuration;
use futures::future::join;
use smallvec::SmallVec;
use std::future::Future;
use std::iter::once;
use std::mem::replace;
use std::sync::atomic::Ordering;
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
    type Transactional = B::Transactional;

    fn transactional(&self) -> &B::Transactional {
        &self.inner.transactional
    }

    fn prepare<'a>(
        &'a self,
        sends: Sends,
        plan: Plan,
        cancel: CancelSignal<'a>,
    ) -> Result<
        impl Future<Output = Result<(), <B::Transactional as Transactional>::Error>> + Send + 'a,
        Sends,
    > {
        let prepare = self
            .inner
            .transactional
            .prepare(sends, self, plan, cancel)?;
        Ok(async move {
            let prepared = prepare.await?;
            *self.inner.prepared.lock() = Publish::Prepared(prepared);
            Ok(())
        })
    }

    fn take_prepared(
        &self,
        _permit: &OpPermit<'_>,
    ) -> Option<<B::Transactional as Transactional>::Prepared> {
        self.inner.prepared.lock().end()
    }

    fn publishing(&self) -> bool {
        self.inner.prepared.lock().open()
    }

    fn give_to_recovery(&self) {
        self.inner.recovery.store(true, Ordering::Release);
    }

    fn recovery_owns(&self) -> bool {
        self.inner.recovery.load(Ordering::Acquire)
    }

    fn planned_len(&self, plan: Plan) -> usize {
        let inner = &*self.inner;
        // The same sources as `decision_run`, by count.
        let source = match (plan, inner.event) {
            (Plan::Attempt { later }, EventRef::Message { .. }) => Source::messages_len(1 + later),
            (Plan::Attempt { .. }, EventRef::Timer(_)) => Source::timer_len(*inner.reload.lock()),
            (Plan::Commit { calls }, _) => Source::messages_len(calls),
        };
        let key = &inner.state_key.key;
        let names = inner.overlay.dirty().touched_collections(key);
        let stage = Stage::staged_len(names.iter().map(|(_, name)| name));
        Run::planned_len(key, source, stage)
    }

    fn decision_run(
        &self,
        stage: &StageResult<B::Cell, B::Checks>,
        completes: Completes<'_>,
    ) -> Option<DecisionRun> {
        let (stage, later) = match stage {
            StageResult::Staged(staged) => {
                let id = staged.id()?;
                let collections = (staged.collections.iter())
                    .map(|staged| {
                        let id = staged.collection.id();
                        (id.state_type(), id.name().clone())
                    })
                    .collect();
                (Stage::Staged { id, collections }, staged.later.clone())
            }
            StageResult::Clean(Clean(later)) => (Stage::Clean, later.clone()),
            StageResult::Rejected(_) | StageResult::Abandoned => return None,
        };
        // A message names the effective dedup id of each completed call, so a
        // deferred reload keeps its identity override. A context commit names
        // only the earlier calls, also in a timer event.
        let source = match (completes, self.inner.event) {
            (Completes::Commit(earlier), _) => {
                Source::Messages(earlier.map_or_else(SmallVec::new, |earlier| {
                    let (head, later) = earlier.evidence();
                    once(head)
                        .chain(later.ids().map(MessageMarker::new))
                        .collect()
                }))
            }
            (Completes::Attempt(_), EventRef::Message { .. }) => Source::Messages(
                once(self.message_marker()?)
                    .chain(later.ids().map(MessageMarker::new))
                    .collect(),
            ),
            (Completes::Attempt(_), EventRef::Timer(fired)) => Source::Timer {
                fired,
                reload: *self.inner.reload.lock(),
            },
        };
        Some(DecisionRun(Run {
            key: self.inner.state_key.key.clone(),
            source,
            stage,
            outputs: SmallVec::new(),
        }))
    }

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
        let mut evidence = new_evidence(inner, &names, self.message_marker(), run);
        // Sends can still change. Protect the state-only outcome before
        // staging.
        if matches!(inner.event, EventRef::Timer(_)) {
            let remaining = *inner.remaining.lock();
            if !remaining.is_zero() {
                let seconds = u64::from(remaining.seconds()) + CLOCK_MARGIN.as_secs();
                if seconds > MAX_CASSANDRA_TTL_SECS.cast_unsigned() {
                    error!("Deferred timer retention exceeds the marker limit");
                    return store(self, StageResult::Abandoned);
                }
                let Ok(ttl) = u32::try_from(seconds) else {
                    return store(self, StageResult::Abandoned);
                };
                evidence.evidence_ttl = inner.dedup_ttl.max(CompactDuration::new(ttl));
            }
        }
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

    async fn checkpoint(
        &self,
    ) -> Result<Checkpoint<'_, <B::Transactional as Transactional>::Committed>, StateAccessError>
    {
        let access = self.attempt_view().lock_accesses().await;
        let permit = self.mutate_permit().await?;
        refuse_after_recovery(self)?;
        // A failed flush leaves the transaction of its serve in the slot. Its
        // call then fails the attempt, and the reset aborts the transaction.
        let emptied = (self.attempt_view())
            .flush(access, &permit, CommitKind::Whole)
            .await?;
        // A dropped dispatch can terminate the event after the flush,
        // even while this commit holds the session permit.
        let prepared = self.inner.prepared.lock().take()?;
        let (completed, batch) = match prepared {
            Some(prepared) => {
                let (completed, batch) = publish(self, prepared, emptied).await?;
                (completed, Some(batch))
            }
            None => (checkpoint(&self.inner, emptied, Extent::Whole).await?, None),
        };
        Ok(Checkpoint {
            _permit: permit,
            completed,
            batch,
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
        // A retained handle must not keep the batch open after cancellation.
        // Release the slot lock before the transaction leaves the batch.
        let slot = replace(&mut *self.inner.prepared.lock(), Publish::Terminated);
        drop(slot);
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
        // The next attempt starts only after the abort and the restore end.
        let abort = (self.inner.transactional).abort_open(self.take_prepared(&permit));
        let alert = RetryAlert::default();
        let restore = restore(self.take_stage(&permit), &alert, || {
            self.inner.termination.is_shutdown()
        });
        let _ = join(abort, restore).await;
        self.discard_dirty(&permit);
        drop(self.take_completion());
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
    fn timer_key(&self) -> Option<Key> {
        Some(self.inner.state_key.key.clone())
    }

    fn reload_time(&self) -> Option<CompactDateTime> {
        match *self.inner.reload.lock() {
            Some(Reload::Timer(timer)) => Some(timer.time),
            _ => None,
        }
    }

    fn set_remaining(&self, remaining: CompactDuration) {
        *self.inner.remaining.lock() = remaining;
    }

    fn set_completion(&self, completion: FinalTimer) {
        *self.inner.completion.lock() = Some(completion);
    }

    fn take_completion(&self) -> Option<FinalTimer> {
        if matches!(self.inner.event, EventRef::Timer(_)) {
            self.inner.completion.lock().take()
        } else {
            None
        }
    }

    fn rejected(&self) -> bool {
        matches!(*self.inner.stage.lock(), Some(StageResult::Rejected(_)))
    }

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
