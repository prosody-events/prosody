//! Execution context for Kafka message and timer event handling.
//!
//! This module defines abstractions for delivering shutdown signals and
//! managing timer scheduling within message handlers. It provides:
//! - `EventContext`: Trait for handler contexts to schedule, unschedule, clear,
//!   and list timers, send records, bind keyed-state descriptors, detect
//!   shutdown, and reach the attempt's batch objects.
//! - `TerminationSignals`: Internal trait for distinguishing shutdown from
//!   message-level cancellation (used by retry middleware).
//! - `PartitionEventContext<T, S>`: Concrete `EventContext` implementation
//!   backed by a `TimerManager<T>` and a per-event keyed-state session `S`.
//! - `DynEventContext`: Object-safe wrapper around any `EventContext`.

use crate::batch::{
    AsyncAccess, AsyncFactory, AsyncHandle, Batch, BatchAccessError, BatchAsyncError, Factory,
    Handle,
};
use crate::codec::ErasedStateCodec;
use crate::consumer::kafka_state::{message_deque_state, message_map_state, message_state};
use crate::consumer::message::ConsumerMessage;
use crate::consumer::middleware::{DispatchProof, checkpoint};
use crate::consumer::partition::ShutdownPhase;
use crate::error::ClassifyError;
use crate::loader::MessageLoader;
use crate::state::collection::StateSession;
use crate::state::descriptor::{
    Registered, StateDescriptor, deque_state, map_state, set_state, value_state,
};
use crate::state::order_codec::Utf8KeyCodec;
use crate::state::session::sealed::StateLifecycle;
use crate::state::session::{EventSession, LifecycleAccess};
use crate::timers::change::apply_by_calls;
use crate::timers::datetime::CompactDateTime;
use crate::timers::error::TimerManagerError;
use crate::timers::store::TriggerStore;
use crate::timers::{TimerChange, TimerManager, TimerRequest, TimerType, Trigger, timer_span};
use crate::{Key, Topic};
use arc_swap::ArcSwapOption;
use async_trait::async_trait;
use dyn_clone::DynClone;
use educe::Educe;
use futures::FutureExt;
use serde::de::StdError;
use std::error::Error;
use std::future::{Future, ready};
use std::ops::AsyncFnOnce;
use std::sync::Arc;
use tokio::select;
use tokio::sync::watch;
use tracing::{Instrument, Span, field::Empty, field::display};

mod erased;

pub use crate::state::erased::{
    BoxDequeState, BoxMapState, BoxSetState, BoxValueState, DynDequeState, DynMapState,
    DynSetState, DynValueState, ErasedCategory, ErasedStateError, StateCursor,
};

/// The error of the batch that an async factory opens.
type BatchError<F> = <<F as AsyncFactory>::Batch as Batch>::Error;

/// Marker trait for errors that can be returned from event context operations.
///
/// This trait is automatically implemented for any type that satisfies the
/// bounds.
pub trait EventContextError: StdError + ClassifyError + Send + Sync + 'static {}

impl<T> EventContextError for T where T: StdError + ClassifyError + Send + Sync + 'static {}

/// Provides cancellation notifications and timer operations to message
/// handlers.
///
/// Handlers receive an implementation of `EventContext` that allows them to:
/// - Await a cancellation signal (includes partition shutdown).
/// - Schedule a new timer for the current message key.
/// - Unschedule one or all existing timers for the key.
/// - Clear any scheduled timers and reschedule a fresh one.
/// - Inspect all scheduled timer execution times for the key.
/// - Hold records to send at a `commit()` or at the end of the attempt.
/// - Check synchronously if cancellation has been requested.
pub trait EventContext: TerminationSignals + Clone + Send + Sync + 'static {
    /// The message payload type events on this context carry.
    ///
    /// Leaf contexts pin it to the consumer's codec payload; wrapper
    /// contexts forward their inner context's payload. Handler traits
    /// bound their contexts with `C: EventContext<Payload = Self::Payload>`,
    /// which is what lets payload-typed capabilities (e.g. the keyed-state
    /// Kafka-message handles) stay fully typed inside generic handlers.
    type Payload: Send + Sync + 'static;

    /// Error type returned by timer-related operations.
    type Error: EventContextError;

    /// The error of a held [`send`](Self::send).
    type SendError: EventContextError + From<BatchAccessError>;

    /// Returns `true` if this message processing has been cancelled.
    ///
    /// Cancellation includes both message-level cancellation and partition
    /// shutdown.
    fn should_cancel(&self) -> bool;

    /// Returns a future that resolves when message processing is cancelled.
    ///
    /// Cancellation includes both message-level cancellation and partition
    /// shutdown.
    fn on_cancel(&self) -> impl Future<Output = ()> + Send + 'static;

    /// Trigger cancellation for this context.
    ///
    /// Signals that the current operation should be cancelled. Handlers should
    /// check `should_cancel()` or await `on_cancel()` and clean up promptly.
    ///
    /// This is used by middleware (e.g., timeout) to signal cancellation while
    /// continuing to wait for the handler to finish cleanup. Calling multiple
    /// times is idempotent.
    fn cancel(&self);

    /// Resets the message-level cancellation flag.
    ///
    /// Called by the canceller after the inner operation completes, so
    /// subsequent retry attempts start with a clean state. This is the
    /// counterpart to [`cancel`](Self::cancel).
    fn uncancel(&self);

    /// Schedule a new timer at the given execution time for this key.
    ///
    /// In a handler call of a consumer, an application timer call changes the
    /// attempt's held timers. The next `commit()` or the end of a
    /// successful attempt applies the change, and a store failure then fails
    /// the attempt. A failed handler call discards the calls that no commit
    /// applied. Other timer types, hooks, and direct mode write at once.
    ///
    /// # Errors
    ///
    /// Returns `Err(Self::Error)` if the context is cancelled or ended, or if
    /// a timer call that writes at once fails in the store or the scheduler.
    fn schedule(
        &self,
        time: CompactDateTime,
        timer_type: TimerType,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// Unschedule all existing timers for this key, then schedule exactly one.
    ///
    /// The call writes the timer at `time` first, then removes the key's other
    /// timers of this type. A crash between the two steps can keep an old
    /// timer, so a timer can fire twice, but the new one is never lost. See
    /// [`schedule`](Self::schedule) for a held call.
    ///
    /// # Errors
    ///
    /// See [`schedule`](Self::schedule).
    fn clear_and_schedule(
        &self,
        time: CompactDateTime,
        timer_type: TimerType,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// Unschedule a single timer for this key at the specified time. See
    /// [`schedule`](Self::schedule) for a held call.
    ///
    /// # Errors
    ///
    /// See [`schedule`](Self::schedule).
    fn unschedule(
        &self,
        time: CompactDateTime,
        timer_type: TimerType,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// Unschedule *all* timers for this key of the specified type. See
    /// [`schedule`](Self::schedule) for a held call.
    ///
    /// # Errors
    ///
    /// See [`schedule`](Self::schedule).
    fn clear_scheduled(
        &self,
        timer_type: TimerType,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// List all scheduled execution times for timers on this key of the
    /// specified type. In a handler call, the list shows the attempt's held
    /// timer calls as applied.
    ///
    /// # Errors
    ///
    /// Returns `Err(Self::Error)` if retrieving times from the persistent
    /// store fails.
    fn scheduled(
        &self,
        timer_type: TimerType,
    ) -> impl Future<Output = Result<Vec<CompactDateTime>, Self::Error>> + Send + 'static;

    /// Return the application timer that still waits for transfer to the queue.
    /// Contexts without a timer manager have no pending transfer.
    ///
    /// # Errors
    ///
    /// Return the timer lookup error.
    fn pending_application_timer(
        &self,
        _time: CompactDateTime,
    ) -> impl Future<Output = Result<Option<Trigger>, Self::Error>> + Send {
        ready(Ok(None))
    }

    /// Return false only if the manager cannot own this application timer.
    /// The defer queue uses this check before it accepts a due timer.
    ///
    /// # Errors
    ///
    /// Returns the timer lookup error.
    fn may_have_application_timer(
        &self,
        time: CompactDateTime,
    ) -> impl Future<Output = Result<bool, Self::Error>> + Send {
        async move {
            Ok(self
                .scheduled(TimerType::Application)
                .await?
                .contains(&time))
        }
    }

    /// Applies held application timer calls. Prosody calls this method at each
    /// `commit()` and at the end of the attempt. It passes the
    /// calls that no earlier flush applied. The default replays the change
    /// through the timer calls of this context. A context that wraps another
    /// forwards this method. The handler's own context holds `send` and
    /// `excise`, so a wrapper below it keeps their defaults.
    ///
    /// # Errors
    ///
    /// Returns the first failure of a timer call. A repeat applies the rest.
    fn apply_timers(
        &self,
        change: &TimerChange,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send {
        apply_by_calls(self, change)
    }

    /// Holds a record for `topic` and `key` until the next mid-handler
    /// commit or the end of the attempt. The payload serializes now. The
    /// flush sends the held records in call order, and a failed delivery
    /// fails the attempt. Each record carries a `record-id` header, and a
    /// replay of the event sends the same values again.
    ///
    /// # Errors
    ///
    /// Returns [`BatchAccessError::Unregistered`] when the consumer has no
    /// producer, as in direct mode. Returns [`BatchAccessError::Terminated`]
    /// when the handler call of the attempt already returned. Returns
    /// [`BatchAccessError::CallLimit`] when the sends of a call from a
    /// transactional input exceed the limit of one call. The attempt then
    /// fails even when the handler ignores the error. A payload that does not
    /// serialize fails `Permanent`.
    fn send(
        &self,
        _topic: Topic,
        _key: &str,
        _payload: Self::Payload,
    ) -> Result<(), Self::SendError> {
        Err(BatchAccessError::Unregistered.into())
    }

    /// Holds an excise record for `topic` and `key`, as [`send`](Self::send)
    /// holds a record.
    ///
    /// # Errors
    ///
    /// See [`send`](Self::send).
    fn excise(&self, _topic: Topic, _key: &str) -> Result<(), BatchAccessError> {
        Err(BatchAccessError::Unregistered)
    }

    /// The per-event keyed-state session descriptor binds operate over.
    ///
    /// Leaf contexts carry the session the partition loop minted for the
    /// event; wrapper contexts forward their inner context's session type
    /// (`type State = C::State`). State itself is Kafka-agnostic, so the
    /// payload tie lives here. The session's loader yields `Self::Payload`,
    /// which keeps Kafka-message handles fully typed inside generic handlers.
    /// [`EventSession`] names no payload; the `Loader` associated type its
    /// [`StateSession`] supertrait carries is fixed to the message loader
    /// here.
    type State: EventSession<Loader: MessageLoader<Payload = Self::Payload>>;

    /// Binds a registered keyed-state collection, returning its typed handle.
    ///
    /// Takes a [`Registered<DESC>`] capability handle, not a raw descriptor, so
    /// a handler can bind only collections it registered — binding an
    /// unregistered one is a compile error, not a runtime one. (The bind-time
    /// registration check the session's engine performs is the backstop for
    /// names that slip past the type system, e.g. through the erased FFI seam.)
    ///
    /// Works in message and timer handlers alike. The returned handle owns a
    /// cheap `Arc`-backed clone of the session, so it is `Send + Sync +
    /// 'static`; repeated binds of one collection share the per-event
    /// transaction.
    ///
    /// A state handle works only during the handler call that got it, so
    /// await all state work before the handler returns. A task that keeps a
    /// handle gets [`StateAccessError::Terminated`] after the return. A handle
    /// from a middleware's context works until Prosody closes the event's
    /// state. See [`HandlerMiddleware`](crate::consumer::middleware::HandlerMiddleware).
    ///
    /// # Errors
    ///
    /// Returns [`StateAccessError::Unavailable`] when keyed state is not
    /// wired, [`StateAccessError::Unregistered`] for a collection never
    /// registered with the consumer, or
    /// [`StateAccessError::IdentityMismatch`] when the registered identity
    /// differs from the descriptor's.
    fn state<DESC>(
        &self,
        registered: Registered<DESC>,
    ) -> Result<DESC::Handle<Self::State>, StateAccessError>
    where
        DESC: StateDescriptor;

    /// Runs `access` on the current attempt's object of a registered batch,
    /// and returns its output. The first access in an attempt makes the
    /// object. Later accesses get the same object until a commit retires it.
    /// The object is available only inside the closure.
    ///
    /// # Errors
    ///
    /// Returns [`BatchAccessError::Terminated`] after the handler call
    /// returned. Returns [`BatchAccessError::Unregistered`] when the
    /// subscription did not register the handle. Returns
    /// [`BatchAccessError::Reentered`] inside an access of the same batch.
    fn batch<F: Factory, R>(
        &self,
        handle: &Handle<F>,
        access: impl FnOnce(&mut F::Batch) -> R,
    ) -> Result<R, BatchAccessError> {
        let session = self
            .state(Registered::new(LifecycleAccess))
            .map_err(|_| BatchAccessError::Terminated)?;
        handle.access(&session.attempt_view(), access)
    }

    /// Runs the async closure `access` on the current attempt's object of a
    /// registered batch whose factory makes it with I/O, and returns its
    /// output. The first access in an attempt makes the object. Later accesses
    /// get the same object until a commit retires it. An access waits while
    /// another access of the same batch runs, and a commit waits for the
    /// access. The closure can use keyed state, because a commit waits for
    /// the closure before it takes the keyed state.
    ///
    /// # Errors
    ///
    /// Returns [`BatchAsyncError::Access`] for the reasons of [`Self::batch`],
    /// and [`BatchAsyncError::Make`] when the factory fails.
    fn batch_async<'a, F, A, R>(
        &'a self,
        handle: &'a AsyncHandle<F>,
        access: A,
    ) -> impl Future<Output = Result<R, BatchAsyncError<BatchError<F>>>> + Send + 'a
    where
        F: AsyncFactory,
        A: AsyncFnOnce(&mut F::Batch) -> R + for<'b> AsyncAccess<'b, F::Batch, Output = R> + 'a,
    {
        async move {
            let session = self
                .state(Registered::new(LifecycleAccess))
                .map_err(|_| BatchAccessError::Terminated)?;
            handle.access(&session.attempt_view(), access).await
        }
    }

    /// Makes the work of the attempt durable inside the handler call. It
    /// flushes the held sends, timer calls, answers, and batch objects through
    /// the two phases of [`crate::batch`]. Then it stages and promotes every
    /// keyed-state collection that the attempt changed. A later failure of the
    /// attempt does not undo it, so the handler must give the same result when
    /// it runs again.
    ///
    /// In a run, a commit at message k also makes messages 1 to k − 1 durable,
    /// and it sends their answers.
    /// A later failure of the run does not process them again. Their offsets
    /// and hooks still wait for the end of the run. A dropped commit cancels
    /// only its wait. Its steps run to their end.
    ///
    /// # Errors
    ///
    /// Returns the error of [`state`](Self::state) when the context has no
    /// keyed-state session. Returns `Terminated` after the handler call
    /// returns or when shutdown stops a step. Returns
    /// [`StateAccessError::Flush`] when a flush fails. Returns the error of
    /// the store when it rejects the stage.
    fn commit(&self) -> impl Future<Output = Result<(), StateAccessError>> + Send {
        checkpoint(self)
    }

    /// Redispatches this context: a copy with the middleware scope of the
    /// session's current attempt. Wrapper contexts forward it, as they forward
    /// [`state`](Self::state). It needs a [`DispatchProof`], which only the
    /// `settle` module can make. A leaked stale clone cannot redispatch
    /// itself.
    ///
    /// The leaf copies into a new inner cell, so a leaked clone of the prior
    /// context keeps its stale scope, so its scope check fails. An
    /// invalidated context stays invalidated. Wrapper contexts forward to
    /// their inner context, so the scope check reaches the whole stack.
    #[must_use]
    fn redispatch(&self, proof: DispatchProof) -> Self;

    /// Return a boxed, type-erased event context for the FFI seam.
    ///
    /// The payload must map to a codec ([`ErasedStateCodec`]) — the erased
    /// state ops recover it from the payload — which every FFI payload does.
    fn boxed(self) -> BoxEventContext<Self::Payload>
    where
        Self::Payload: ErasedStateCodec,
    {
        Box::new(self)
    }
}

/// Distinguishes shutdown signals from message-level cancellation.
///
/// This trait is used internally by the retry middleware to determine whether
/// to abort immediately (shutdown) or treat cancellation as a transient error
/// and continue retrying (message cancellation).
///
/// - **Shutdown**: Partition revoked or consumer stopping. Processing must stop
///   immediately to release the partition.
/// - **Message cancellation**: Requested by middleware (e.g., timeout). Should
///   be treated as a transient error; retry logic should continue.
///
/// # Note
///
/// This trait is a supertrait of [`EventContext`] and must be public, but it is
/// considered an implementation detail. External users should not rely on these
/// methods directly.
pub trait TerminationSignals {
    /// Returns `true` if shutdown has been requested.
    ///
    /// Shutdown means the partition is being revoked or the consumer is
    /// stopping. Processing must abort immediately.
    fn is_shutdown(&self) -> bool;

    /// Returns `true` if message-level cancellation has been requested.
    ///
    /// Message cancellation should be treated as a transient error by retry
    /// logic, not as a signal to abort.
    fn is_message_cancelled(&self) -> bool;

    /// Returns a future that resolves when shutdown is requested.
    ///
    /// Use this in `select!` to abort retry sleep on shutdown while ignoring
    /// message-level cancellation.
    fn on_shutdown(&self) -> impl Future<Output = ()> + Send + 'static;

    /// Returns a future that resolves when message-level cancellation is
    /// requested.
    fn on_message_cancelled(&self) -> impl Future<Output = ()> + Send + 'static;
}

mod partition;
pub use partition::PartitionEventContext;

pub use erased::{BoxEventContext, BoxEventContextError, DynEventContext};

/// The keyed-state capability error, raised by the [`EventContext`] state
/// surface and by descriptor binds. Defined in [`crate::state`] (its
/// `IdentityMismatch` embeds state's `StructuralIdentity`) and re-exported here
/// so the capability's error keeps its `EventContext`-local path.
pub use crate::state::StateAccessError;

#[cfg(test)]
mod tests;
