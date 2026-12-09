//! The per-event keyed-state session and its operations.

use super::checkpoint::{Extent, checkpoint, run_to_end};
use super::sealed::{MutatePermit, OpPermit, SessionGate};
use super::{SessionInner, SessionParts};
use crate::batch::{Access, AttemptGate, HandleScope};
use crate::state::access::StateAccessError;
use crate::state::cell::Projection;
use crate::state::cell_key::{CellKey, CellRef, Scan, Section};
use crate::state::descriptor::StructuralIdentity;
use crate::state::dirty::Layer;
use crate::state::identity::CollectionId;
use crate::state::overlay::Overlay;
use crate::state::registry::CollectionDef;
use crate::state::store::{Answers, CellRead, ReadBatch};
use crate::state::{StateBackend, StateName, StateType, StoreOutcome};
use async_stream::try_stream;
use bytes::Bytes;
use futures::stream::{Stream, StreamExt};
use parking_lot::Mutex as SyncMutex;
use std::fmt;
use std::sync::Arc;

/// The real per-event session over a partition's cell store.
///
/// One session is minted per event by the partition's state manager; clones
/// share the per-event dirty overlay and reload-marker override plus the
/// cross-event singletons. `B` is the per-partition `StateBackend` bundle;
/// `L` is the message loader.
pub struct KeyedStateSession<B, L>
where
    B: StateBackend,
{
    pub(super) inner: Arc<SessionInner<B, L>>,
    /// The scope of this clone. [`Clone`] copies it. Only
    /// [`StateLifecycle::repin`] and [`StateLifecycle::in_call`] make a clone
    /// with another scope.
    pub(super) scope: HandleScope,
}

impl<B, L> Clone for KeyedStateSession<B, L>
where
    B: StateBackend,
{
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            scope: self.scope,
        }
    }
}

impl<B, L> fmt::Debug for KeyedStateSession<B, L>
where
    B: StateBackend,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KeyedStateSession")
            .field("state_key", &self.inner.state_key)
            .field("event", &self.inner.event)
            .finish_non_exhaustive()
    }
}

impl<B, L> KeyedStateSession<B, L>
where
    B: StateBackend,
{
    /// Creates a session for one event, wrapping the partition's cell store in
    /// a per-event `Overlay` over the shared dirty workspace.
    #[must_use]
    pub fn new(parts: SessionParts<B, L>) -> Self {
        let SessionParts {
            cell,
            dirty,
            dedup,
            loader,
            registry,
            state_key,
            event,
            dedup_ttl,
            checks,
            routes,
            termination,
        } = parts;
        let inner = Arc::new(SessionInner {
            stage: SyncMutex::new(None),
            overlay: Overlay::new(dirty, cell),
            dedup,
            loader,
            registry,
            state_key,
            event,
            dedup_ttl,
            checks,
            routes,
            termination,
            reload_marker: SyncMutex::new(None),
            gate: SessionGate::new(),
            attempt_gate: AttemptGate::default(),
        });
        let scope = inner.attempt_gate.dispatch_scope();
        Self { inner, scope }
    }

    /// The collection id for `(state_type, name)` under this session's key.
    fn id_for(&self, state_type: StateType, name: &StateName) -> CollectionId {
        CollectionId::new(self.inner.state_key.clone(), state_type, name.clone())
    }

    /// The session's opaque capability slot — see
    /// [`StateSession::Loader`](crate::state::collection::StateSession::Loader).
    pub(in crate::state) fn message_loader(&self) -> &L {
        &self.inner.loader
    }

    /// Acquires the session operation gate for one command — the owner
    /// engine's read state. See [`SessionGate`].
    pub(in crate::state) async fn permit(&self) -> OpPermit<'_> {
        self.inner.gate.read().await
    }

    /// What this clone's handles may do now, per its scope.
    fn access(&self) -> Access {
        self.inner.attempt_gate.access(self.scope)
    }

    /// The registry's operational settings for the name, defaults included. A
    /// collection binding captures it once, so every configuration query
    /// inside a scoped operation answers from one snapshot.
    pub(in crate::state) fn collection_def(
        &self,
        state_type: StateType,
        name: &StateName,
    ) -> CollectionDef {
        self.inner.registry.def_for(state_type, name)
    }

    /// Returns `true` once the partition is shutting down, the event has been
    /// cancelled, or this clone's scope ended. The owner engine guards every
    /// command on this.
    pub(in crate::state) fn is_terminated(&self) -> bool {
        self.inner.termination.is_terminated() || self.access() == Access::Refused
    }

    /// Validates that the keyed-state collection named `(state_type, name)` is
    /// registered with the asserted structural identity, returning the
    /// canonical [`StateName`].
    ///
    /// # Errors
    ///
    /// Returns [`StateAccessError::Unregistered`] for an unknown name, or
    /// [`StateAccessError::IdentityMismatch`] when the registered identity
    /// differs from the asserted one.
    pub(in crate::state) fn verify_state_registration(
        &self,
        name: &'static str,
        state_type: StateType,
        identity: &StructuralIdentity,
    ) -> Result<StateName, StateAccessError> {
        let Some((state_name, registered)) = self.inner.registry.lookup(state_type, name) else {
            return Err(StateAccessError::Unregistered { name });
        };
        if registered.identity != *identity {
            return Err(StateAccessError::IdentityMismatch {
                stored: registered.identity.clone(),
                asserted: identity.clone(),
            });
        }
        Ok(state_name.clone())
    }

    /// Reads one projected cell through the event overlay.
    ///
    /// # Errors
    ///
    /// Returns the store error.
    pub(in crate::state) async fn get<P: Projection>(
        &self,
        state_type: StateType,
        name: &StateName,
        cell: CellRef<'_>,
    ) -> Result<Option<P::Payload>, StateAccessError>
    where
        B::Cell: CellRead<P>,
    {
        let id = self.id_for(state_type, name);
        let committed = self
            .inner
            .overlay
            .get::<P>(&id, cell)
            .await
            .map_err(|e| StateAccessError::store(&e))?;
        Ok(committed.into_inner())
    }

    /// Reads one projected answer for each coordinate in input order.
    ///
    /// # Errors
    ///
    /// Returns the store error.
    pub(in crate::state) async fn get_many<P: Projection>(
        &self,
        state_type: StateType,
        name: &StateName,
        section: Section,
        batch: &ReadBatch<'_>,
    ) -> Result<Answers<Option<P::Payload>>, StateAccessError>
    where
        B::Cell: CellRead<P>,
    {
        let id = self.id_for(state_type, name);
        self.inner
            .overlay
            .get_many::<P>(&id, section, batch)
            .await
            .map_err(|e| StateAccessError::store(&e))
    }

    /// The single-section, start-anchored, bidirectional range primitive: a
    /// lazy stream of the visible committed cells in `coordinate` byte order.
    pub(in crate::state) fn scan<'a, P: Projection>(
        &'a self,
        state_type: StateType,
        name: &'a StateName,
        scan: Scan<'a>,
    ) -> impl Stream<Item = Result<(CellKey, P::Payload), StateAccessError>> + Send + use<'a, B, L, P>
    where
        B::Cell: CellRead<P>,
    {
        let id = self.id_for(state_type, name);
        // `id` is local to the generator, so `scan` unifies its lifetime
        // with an owned overlay; the caller's `Copy` `Scan<'a>` rides in
        // directly (it is covariant, so it coerces to that shorter scope).
        let overlay = self.inner.overlay.clone();
        try_stream! {
            let inner = overlay.scan::<P>(&id, scan);
            futures::pin_mut!(inner);
            while let Some(item) = inner.next().await {
                yield item.map_err(|e| StateAccessError::store(&e))?;
            }
        }
    }

    /// Acquires the operation gate for a mutator, then applies the one total
    /// admission order under the held permit before returning the witness:
    ///
    /// 1. **scope**: a handle whose scope ended errors
    ///    [`StateAccessError::Terminated`].
    /// 2. **closed**: the state closed, so a mutation of the current attempt
    ///    errors [`StateAccessError::SessionClosed`].
    /// 3. **termination**: shutdown or cancellation errors
    ///    [`StateAccessError::Terminated`].
    ///
    /// The closed check runs before the termination check. So a mutation of
    /// the current attempt after the close classifies `SessionClosed`, even
    /// under shutdown or cancellation.
    ///
    /// # Errors
    ///
    /// [`StateAccessError::Terminated`] for an ended scope or a
    /// shutting-down/cancelled session, or [`StateAccessError::SessionClosed`]
    /// once the state has closed.
    pub(in crate::state) async fn mutate_permit(
        &self,
    ) -> Result<MutatePermit<'_>, StateAccessError> {
        let permit = self.permit().await;
        self.check_write_admission(&permit)?;
        Ok(MutatePermit::witness(permit))
    }

    /// The one total write-admission order, applied under a held `permit` — the
    /// single definition [`Self::mutate_permit`] runs to mint its witness and
    /// the owner engine re-runs before each staged mutation. See
    /// [`Self::mutate_permit`] for the order and why it is that order.
    ///
    /// # Errors
    ///
    /// As [`Self::mutate_permit`].
    pub(in crate::state) fn check_write_admission(
        &self,
        _permit: &OpPermit<'_>,
    ) -> Result<(), StateAccessError> {
        match self.access() {
            Access::Refused => Err(StateAccessError::Terminated),
            Access::Read => Err(StateAccessError::SessionClosed),
            Access::Write if self.inner.termination.is_terminated() => {
                Err(StateAccessError::Terminated)
            }
            Access::Write => Ok(()),
        }
    }

    /// Stages one already-encoded mutation into this event's dirty overlay —
    /// the synchronous, infallible sink a scoped collection invocation replays
    /// its journal through. `Some(bytes)` stages a write, `None` an absence.
    ///
    /// `permit` is the admission witness: the replay runs under the write hold
    /// the invocation took, and a `&MutatePermit` derefs to one, so "staged
    /// without the gate" does not compile. It is never inspected.
    pub(in crate::state) fn stage_cell(
        &self,
        _permit: &OpPermit<'_>,
        state_type: StateType,
        name: &StateName,
        cell: &CellKey,
        value: Option<Bytes>,
    ) {
        let id = self.id_for(state_type, name);
        let layer = self.writes();
        match value {
            Some(bytes) => layer.set_owned(&id, cell, bytes),
            None => layer.clear(&id, cell),
        }
    }

    /// Stages one section's dirty clear marker — the sink a whole-layout reset
    /// replays through, one entry per declared section. Within this event the
    /// section reads as "deleted at this program point": a read answers
    /// absence, a scan yields only cells staged after the clear, and later
    /// writes repopulate it. Same admission witness as [`Self::stage_cell`].
    pub(in crate::state) fn stage_section_clear(
        &self,
        _permit: &OpPermit<'_>,
        state_type: StateType,
        name: &StateName,
        section: Section,
    ) {
        let id = self.id_for(state_type, name);
        self.writes().clear_section(&id, section);
    }

    /// The layer that takes this session's writes and rollbacks: the call
    /// layer after a run's first call, else the base layer. A single event
    /// never opens a run, so it writes only the base.
    fn writes(&self) -> &Layer {
        let dirty = self.inner.overlay.dirty();
        if self.inner.attempt_gate.run_view().writes_call_layer() {
            dirty.call()
        } else {
            dirty.base()
        }
    }

    /// Checkpoints one collection: the engine command behind every handle's
    /// `commit()`. The contract lives on the
    /// [`collection`](crate::state::collection) module's mid-handler
    /// durability section.
    ///
    /// Returns [`StoreOutcome::Applied`] when the collection had buffered
    /// changes, or [`StoreOutcome::NoOp`].
    ///
    /// The steps run on their own task, which takes the session gate. So the
    /// caller must not hold a permit. The attempt's batch work flushes first,
    /// so a commit never makes keyed state durable ahead of the work that the
    /// handler batched.
    ///
    /// # Errors
    ///
    /// Returns the admission error. Returns `Terminated` or
    /// [`StateAccessError::Flush`] when the batch work did not flush, and then
    /// it writes nothing. Returns the store's rejection of the stage after a
    /// restore, and the buffer stays whole. Returns `Terminated` when shutdown
    /// or the end of the event stops a step.
    pub(in crate::state) async fn commit(
        &self,
        state_type: StateType,
        name: &StateName,
    ) -> Result<StoreOutcome, StateAccessError>
    where
        L: Clone + Send + Sync + 'static,
    {
        let session = self.clone();
        let id = self.id_for(state_type, name);
        run_to_end(self, async move {
            let permit = session.mutate_permit().await?;
            let inner = &*session.inner;
            let emptied = inner
                .attempt_gate
                .attempt_view(session.scope)
                .flush(&permit)
                .await?;
            if !inner.overlay.dirty().collection_dirty(&id) {
                return Ok(StoreOutcome::NoOp);
            }
            checkpoint(inner, emptied, Extent::Collection(id)).await?;
            Ok(StoreOutcome::Applied)
        })
        .await
    }

    /// Discards the collection's buffered uncommitted ops mid-handler — the
    /// engine command behind every handle's `rollback()`, and
    /// [`Self::commit`]'s discard twin. The contract lives on the
    /// [`collection`](crate::state::collection) module's mid-handler durability
    /// section.
    ///
    /// Returns [`StoreOutcome::Applied`] when buffered ops were discarded, or
    /// [`StoreOutcome::NoOp`] on an empty, closed, stale, or terminated
    /// session. In a run, it discards only the current call's changes, and
    /// the base keeps the changes of the earlier calls.
    pub(in crate::state) async fn rollback(
        &self,
        state_type: StateType,
        name: &StateName,
    ) -> StoreOutcome {
        // Rollback takes the session gate here, not in the engine. Each handle
        // path is one delegating call. The gate orders the drain with the
        // stage, promote, and drain of `commit()`. A closed session discards
        // nothing, because the attempt stage or the settle boundary closed it. The
        // signature cannot return `SessionClosed`, so a closed session returns
        // `NoOp`.
        let permit = self.permit().await;
        // The infallible signature reports every admission refusal as `NoOp`.
        if self.check_write_admission(&permit).is_err() {
            return StoreOutcome::NoOp;
        }
        let id = self.id_for(state_type, name);
        let layer = self.writes();
        // Peek-then-drain is race-free under the held gate permit: no other
        // session op can interleave between the probe and the drain.
        if !layer.collection_dirty(&id) {
            return StoreOutcome::NoOp;
        }
        layer.remove_collection(&id);
        StoreOutcome::Applied
    }
}
