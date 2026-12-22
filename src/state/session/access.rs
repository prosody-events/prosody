//! Descriptor access to the lifecycle and marker of an event session.

use super::sealed::{MarkerIdentity, MessageMarker, Reload};
use crate::Key;
use crate::consumer::event_context::EventContext;
use crate::consumer::middleware::defer::timer::FinalTimer;
use crate::state::CollectionKindId;
use crate::state::access::StateAccessError;
use crate::state::collection::StateSession;
use crate::state::descriptor::{
    DescriptorIdentity, Registered, SealedDescriptor, StateDescriptor, StructuralIdentity,
};
use crate::state::registry::CollectionDef;
use crate::timers::datetime::CompactDateTime;
use crate::timers::duration::CompactDuration;
use uuid::Uuid;

/// Crate-private descriptor reaching a session through the one public
/// [`EventContext::state`] method — the sole state surface wrapper contexts
/// forward. Binding it yields the session itself (`Handle<S> = S`), so the
/// settlement boundary drives the full sealed [`StateLifecycle`] on it.
///
/// This is the **settlement surface**: the sealed [`StateLifecycle`] verbs.
/// It is `pub(crate)` so that framework code in other modules can name it.
/// No crate-wide accessor exists. Code outside settle must write
/// `context.state(Registered::new(LifecycleAccess))` and
/// `use sealed::StateLifecycle` by hand, so each use stays easy to find. The
/// batch module, the event contexts, and the fold of dedup ids over a run also
/// bind it.
///
/// [`EventContext::state`]: crate::consumer::event_context::EventContext::state
#[derive(Clone, Copy, Debug)]
pub(crate) struct LifecycleAccess;

impl DescriptorIdentity for LifecycleAccess {
    /// Inert: [`LifecycleAccess::bind`](StateDescriptor::bind) returns the
    /// session verbatim without validating registration, and `LifecycleAccess`
    /// is never registered, so neither `name` nor `structural_identity` is ever
    /// consulted. They exist only to satisfy the [`StateDescriptor`]
    /// supertrait.
    fn name(&self) -> &'static str {
        "\u{0}lifecycle"
    }

    fn structural_identity(&self) -> StructuralIdentity {
        StructuralIdentity {
            kind: CollectionKindId::Value,
            format_id: "\u{0}framework-lifecycle",
            resolver_id: None,
            key_format_id: "\u{0}framework-lifecycle",
        }
    }
}

impl SealedDescriptor for LifecycleAccess {}

impl StateDescriptor for LifecycleAccess {
    type Handle<S: StateSession> = S;

    /// Returns the session itself — the lifecycle tunnel binds no typed handle
    /// and validates no registration; the boundary drives the sealed
    /// [`StateLifecycle`] on the returned session. Every real caller binds a
    /// [`EventSession`], so the returned `S` carries the full lifecycle.
    fn bind<S: StateSession>(self, session: &S) -> Result<S, StateAccessError> {
        Ok(session.clone())
    }

    /// No-op: the lifecycle tunnel carries no operational settings, so it keeps
    /// the default [`collection_def`](StateDescriptor::collection_def) and the
    /// inherited fluent setters are unreachable no-ops.
    fn with_collection_def(self, _def: CollectionDef) -> Self {
        self
    }
}

/// The marker-identity handle of the defer reload, the dedup filter, and the
/// failure topic. It wraps a session clone but exposes only the
/// [`MarkerIdentity`] methods. It never gives the raw session, so it cannot
/// call the settlement methods.
pub(crate) struct MarkerHandle<S>(S);

impl<S: MarkerIdentity> MarkerHandle<S> {
    pub(crate) fn timer_key(&self) -> Option<Key> {
        self.0.timer_key()
    }

    pub(crate) fn reload_time(&self) -> Option<CompactDateTime> {
        self.0.reload_time()
    }

    pub(crate) fn set_remaining(&self, remaining: CompactDuration) {
        self.0.set_remaining(remaining);
    }

    pub(crate) fn set_completion(&self, completion: FinalTimer) {
        self.0.set_completion(completion);
    }

    #[cfg(test)]
    pub(crate) fn take_completion(&self) -> Option<FinalTimer> {
        self.0.take_completion()
    }

    pub(crate) fn rejected(&self) -> bool {
        self.0.rejected()
    }

    /// Sets the deferred-reload identity override — see
    /// [`MarkerIdentity::set_reload`].
    pub(crate) fn set_reload(&self, reload: Reload) {
        self.0.set_reload(reload);
    }

    /// The message commit-marker identity — see
    /// [`MarkerIdentity::message_marker`].
    pub(crate) fn message_marker(&self) -> Option<MessageMarker> {
        self.0.message_marker()
    }

    /// The source of the handler's sends — see
    /// [`MarkerIdentity::send_source`].
    pub(crate) fn send_source(&self) -> Uuid {
        self.0.send_source()
    }
}

/// Crate-private descriptor binding a session's marker-identity surface,
/// forwarded through the one public [`EventContext::state`] method exactly as
/// [`LifecycleAccess`] is. Binding yields a [`MarkerHandle`], never the raw
/// session, so the audience reaches only the [`MarkerIdentity`] methods.
///
/// Deliberately a full sibling of `LifecycleAccess` rather than a shared
/// generic descriptor — the two distinct bound `Handle` types are the tunnel
/// split itself.
///
/// [`EventContext::state`]: crate::consumer::event_context::EventContext::state
#[derive(Clone, Copy, Debug)]
pub(crate) struct MarkerAccess;

impl DescriptorIdentity for MarkerAccess {
    /// Inert, exactly as [`LifecycleAccess`]: `MarkerAccess` is never
    /// registered, so neither field is consulted — they satisfy the
    /// [`StateDescriptor`] supertrait only.
    fn name(&self) -> &'static str {
        "\u{0}marker"
    }

    fn structural_identity(&self) -> StructuralIdentity {
        StructuralIdentity {
            kind: CollectionKindId::Value,
            format_id: "\u{0}framework-marker",
            resolver_id: None,
            key_format_id: "\u{0}framework-marker",
        }
    }
}

impl SealedDescriptor for MarkerAccess {}

impl StateDescriptor for MarkerAccess {
    type Handle<S: StateSession> = MarkerHandle<S>;

    /// Wraps the session in a [`MarkerHandle`], validating no registration —
    /// the marker tunnel carries no typed collection.
    fn bind<S: StateSession>(self, session: &S) -> Result<MarkerHandle<S>, StateAccessError> {
        Ok(MarkerHandle(session.clone()))
    }

    /// No-op: the marker tunnel carries no operational settings.
    fn with_collection_def(self, _def: CollectionDef) -> Self {
        self
    }
}

/// Crate-private extension giving the defer reload and the dedup filter
/// one-call access to their event's [`MarkerHandle`]
/// through the public [`EventContext::state`] method.
pub(crate) trait MarkerAccessExt: EventContext {
    /// Binds the event's marker-identity handle. Fails with
    /// [`StateAccessError`] only when the context is terminated;
    /// [`MarkerAccess`] is otherwise registration-independent.
    fn marker_identity(&self) -> Result<MarkerHandle<Self::State>, StateAccessError> {
        self.state(Registered::new(MarkerAccess))
    }
}

impl<C: EventContext> MarkerAccessExt for C {}
