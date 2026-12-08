//! The per-event keyed-state session and its operations.

use super::checkpoint::{Checkpointed, checkpoint, run_to_end};
use super::sealed::{MutatePermit, OpPermit, SessionGate};
use super::{AttemptEpoch, SessionInner, SessionParts};
use crate::batch::HoldGate;
use crate::state::access::StateAccessError;
use crate::state::cell::Projection;
use crate::state::cell_key::{CellKey, CellRef, Scan, Section};
use crate::state::descriptor::StructuralIdentity;
use crate::state::dirty::{Layer, TouchedCollectionNames};
use crate::state::identity::CollectionId;
use crate::state::marker::RunList;
use crate::state::overlay::Overlay;
use crate::state::registry::CollectionDef;
use crate::state::store::{Answers, CellRead, ReadBatch};
use crate::state::{StateBackend, StateName, StateType, StoreOutcome};
use async_stream::try_stream;
use bytes::Bytes;
use futures::stream::{Stream, StreamExt};
use parking_lot::{Mutex as SyncMutex, RwLock};
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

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
    /// This clone's pinned attempt epoch, copied verbatim by [`Clone`] and
    /// living OUTSIDE the shared `inner` so a leaked clone (or a clone of a
    /// clone) keeps its stale pin and can never re-pin itself. Only the
    /// crate-internal [`StateLifecycle::repin`]
    /// mints a clone re-pinned to the live epoch.
    pub(super) pinned: AttemptEpoch,
}

impl<B, L> Clone for KeyedStateSession<B, L>
where
    B: StateBackend,
{
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            pinned: self.pinned,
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
        Self {
            inner: Arc::new(SessionInner {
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
                terminated: AtomicBool::new(false),
                gate: SessionGate::new(),
                hold: HoldGate::default(),
                epoch: RwLock::new(AttemptEpoch::INITIAL),
            }),
            // A freshly-minted session is attempt 1: `pinned == *epoch.read()`.
            pinned: AttemptEpoch::INITIAL,
        }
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

    /// The session's live attempt epoch. A one-line copy-out: the leaf
    /// `RwLock` read guard is dropped before returning, so it is never held
    /// across an `.await`.
    pub(super) fn current_epoch(&self) -> AttemptEpoch {
        *self.inner.epoch.read()
    }

    /// Bumps the live attempt epoch to the next value. It is the only epoch
    /// writer. [`StateLifecycle::reset`] and [`StateLifecycle::next_call`]
    /// call it, each under the held gate permit. The lock order is always
    /// the gate, then the epoch, so no lock-order cycle exists. The write
    /// guard drops before the function returns, so it never crosses an
    /// `.await`.
    pub(super) fn bump_epoch(&self) {
        let mut epoch = self.inner.epoch.write();
        *epoch = epoch.next();
    }

    /// Acquires the session operation gate for one command — the owner
    /// engine's read state. See [`SessionGate`].
    pub(in crate::state) async fn permit(&self) -> OpPermit<'_> {
        self.inner.gate.read().await
    }

    /// Whether this handle/session clone's pinned epoch still equals the live
    /// session epoch. `false` once the epoch moved (see
    /// [`Self::bump_epoch`]). It is the pin half of the owner engine's live
    /// guard, of the mutator admission order, and of [`Self::rollback`]'s
    /// `NoOp` guard.
    pub(in crate::state) fn attempt_current(&self) -> bool {
        self.pinned == self.current_epoch()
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

    /// Returns `true` once the partition is shutting down or the event has been
    /// cancelled. The owner engine guards every command on this.
    pub(in crate::state) fn is_terminated(&self) -> bool {
        self.inner.termination.is_terminated() || self.inner.terminated.load(Ordering::Relaxed)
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
    /// 1. **pin** — a stale attempt (this handle outlived its dispatch and the
    ///    epoch was bumped) errors [`StateAccessError::Terminated`].
    /// 2. **closed** — the settle boundary already closed the session, so an
    ///    own-event mutation past the settle window errors
    ///    [`StateAccessError::SessionClosed`].
    /// 3. **termination** — shutdown or cancellation errors
    ///    [`StateAccessError::Terminated`].
    ///
    /// The pin check runs first. So a mutation under a still-current pin
    /// classifies `SessionClosed` rather than `Terminated`, even under
    /// shutdown or cancellation.
    ///
    /// The permit is held across all three checks. The epoch bump needs the
    /// gate exclusively, so the pin stays stable between the check and the
    /// return.
    ///
    /// # Errors
    ///
    /// [`StateAccessError::Terminated`] on a stale attempt or a
    /// shutting-down/cancelled session, or [`StateAccessError::SessionClosed`]
    /// once the settle boundary has closed the session.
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
        permit: &OpPermit<'_>,
    ) -> Result<(), StateAccessError> {
        if !self.attempt_current() {
            return Err(StateAccessError::Terminated);
        }
        if permit.is_closed() {
            return Err(StateAccessError::SessionClosed);
        }
        if self.is_terminated() {
            return Err(StateAccessError::Terminated);
        }
        Ok(())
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
        if self.inner.hold.run().layered() {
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
    /// The steps run on their own task under one mutate permit, so the
    /// caller holds no permit. The attempt's batch work flushes first, so a
    /// commit never makes keyed state durable ahead of the work that the
    /// handler batched. No type ties the flush to the stage, so keep both in
    /// this one task.
    ///
    /// # Errors
    ///
    /// An admission refusal. `Terminated` or [`StateAccessError::Apply`] when
    /// the batch work did not flush, and then it writes nothing. The store's
    /// rejection of the stage, after a restore; the buffer stays whole.
    /// `Terminated` when shutdown stops the stage or the promote.
    pub(in crate::state) async fn commit(
        &self,
        state_type: StateType,
        name: &StateName,
    ) -> Result<StoreOutcome, StateAccessError>
    where
        L: Send + Sync + 'static,
    {
        let session = self.clone();
        let id = self.id_for(state_type, name);
        run_to_end(async move {
            let permit = session.mutate_permit().await?;
            let inner = &*session.inner;
            inner.hold.holds(session.pinned).commit(&permit).await?;
            let dirty = inner.overlay.dirty().collection_dirty(&id);
            let names = TouchedCollectionNames::from_iter(
                dirty.then(|| (id.state_type(), id.name().clone())),
            );
            Ok(
                match checkpoint(inner, names, None, RunList::default()).await? {
                    Checkpointed::Empty => StoreOutcome::NoOp,
                    Checkpointed::Direct | Checkpointed::Promoted(_) => StoreOutcome::Applied,
                },
            )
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
    /// [`StoreOutcome::NoOp`] on an empty, closed, stale-pinned, or terminated
    /// session. In a run, it discards only the current call's changes, and
    /// the base keeps the changes of the earlier calls.
    pub(in crate::state) async fn rollback(
        &self,
        state_type: StateType,
        name: &StateName,
    ) -> StoreOutcome {
        // Rollback takes the session gate here, not in the engine. Each handle
        // path is one delegating call. The gate serializes the drain with the
        // stage, promote, and drain of commit(). The gate's phase also keeps
        // the infallible contract. A closed session discards nothing. The seal
        // or the settle boundary closes it. The signature cannot return
        // `SessionClosed`, so a closed session gives `NoOp`.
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
