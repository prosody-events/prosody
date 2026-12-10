//! The event context adapter used by language clients.

use crate::Topic;
use crate::batch::BatchAccessError;
use crate::batch::erased::{DynBatch, ErasedBatchError, ErasedHandle};
use crate::state::erased::Erased;
use crate::state::session::LifecycleAccess;
use crate::state::session::sealed::StateLifecycle;

use super::{
    BoxDequeState, BoxMapState, BoxSetState, BoxValueState, CompactDateTime, ConsumerMessage,
    DynClone, ErasedStateCodec, ErasedStateError, Error, EventContext, EventContextError,
    Registered, StateSession, TimerType, Utf8KeyCodec, async_trait, deque_state, map_state,
    message_deque_state, message_map_state, message_state, set_state, value_state,
};

/// Object-safe boxed event context
pub type BoxEventContext<P> = Box<dyn DynEventContext<Payload = P>>;

/// Boxed error type for object-safe contexts.
pub type BoxEventContextError = Box<dyn EventContextError>;

impl Error for BoxEventContextError {}

/// Object-safe version of `EventContext` with boxed futures and errors.
///
/// Allows using `EventContext` trait objects where return types must be named.
///
/// # Object safety
///
/// Every method resolves to an object-safe shape: the timer ops are `async fn`
/// (boxed by `#[async_trait]`), `should_cancel` is a synchronous `bool`, and
/// the seven keyed-state vend methods are synchronous fallible `fn`s returning
/// a boxed erased handle (`Result<Box<dyn Dyn*State>, ErasedStateError>`).
/// `batch` takes its factory and its access as `&mut dyn FnMut`, and
/// `batch_async` is an `async fn` boxed by `#[async_trait]`. `send` and
/// `excise` are synchronous and take plain values.
#[async_trait]
pub trait DynEventContext: DynClone + Send + Sync + 'static {
    /// The message payload type events on this context carry; mirrors
    /// [`EventContext::Payload`] so `Box<dyn DynEventContext<Payload = P>>`
    /// keeps the payload nameable across the type-erased FFI boundary.
    type Payload: Send + Sync + 'static;

    /// Async wait for message cancellation signal (includes partition
    /// shutdown).
    async fn on_cancel(&self);

    /// Schedule a timer for the current key.
    ///
    /// # Errors
    ///
    /// Returns an error if scheduling fails.
    async fn schedule(
        &self,
        time: CompactDateTime,
        timer_type: TimerType,
    ) -> Result<(), BoxEventContextError>;

    /// Unschedule all existing timers and schedule a new one.
    async fn clear_and_schedule(
        &self,
        time: CompactDateTime,
        timer_type: TimerType,
    ) -> Result<(), BoxEventContextError>;

    /// Unschedule a specific timer.
    async fn unschedule(
        &self,
        time: CompactDateTime,
        timer_type: TimerType,
    ) -> Result<(), BoxEventContextError>;

    /// Unschedule all timers of the specified type.
    async fn clear_scheduled(&self, timer_type: TimerType) -> Result<(), BoxEventContextError>;

    /// List scheduled execution times for the specified type.
    async fn scheduled(
        &self,
        timer_type: TimerType,
    ) -> Result<Vec<CompactDateTime>, BoxEventContextError>;

    /// Synchronously check if message cancellation has been requested (includes
    /// partition shutdown).
    fn should_cancel(&self) -> bool;

    /// The erased form of [`EventContext::batch`] for a language client.
    /// `make` makes the object at the first access in the attempt, on the
    /// caller's thread. Prosody calls `access` once, with the object, under
    /// the slot mutex. In `access`, downcast the object and keep a reference
    /// to it. Run no client code there. Prosody ends the object as
    /// [`DynBatch::abort`] describes.
    ///
    /// A factory that makes its object with I/O, such as a database
    /// transaction, has no `make` here. Its binding refuses this access with
    /// its own error, and the user calls the async accessor.
    ///
    /// # Errors
    ///
    /// Returns [`ErasedBatchError::Access`] for the reasons of
    /// [`EventContext::batch`]. Returns the error of `make`, or
    /// [`ErasedBatchError::MissingMethod`] when its object lacks a method
    /// that the definition needs.
    fn batch(
        &self,
        handle: &ErasedHandle,
        make: &mut dyn FnMut() -> Result<Box<dyn DynBatch>, ErasedBatchError>,
        access: &mut dyn for<'b> FnMut(&'b dyn DynBatch),
    ) -> Result<(), ErasedBatchError>;

    /// The erased form of [`EventContext::batch_async`] for a language
    /// client. The definition's factory makes the object at the first access
    /// in the attempt. Concurrent first accesses can each make an object.
    /// Each access then gets the same object. Prosody ends every other object
    /// as [`DynBatch::abort`] describes. Prosody calls `access` as
    /// [`batch`](Self::batch) does.
    ///
    /// # Errors
    ///
    /// See [`batch`](Self::batch). The factory's error takes the place of
    /// the error of `make`.
    async fn batch_async(
        &self,
        handle: &ErasedHandle,
        access: &mut (dyn for<'b> FnMut(&'b dyn DynBatch) + Send),
    ) -> Result<(), ErasedBatchError>;

    /// The erased form of [`EventContext::send`]: holds a record for `topic`
    /// and `key` until the next commit or the end of the attempt.
    ///
    /// # Errors
    ///
    /// The errors of [`EventContext::send`], with their categories.
    fn send(&self, topic: Topic, key: &str, payload: Self::Payload)
    -> Result<(), ErasedStateError>;

    /// The erased form of [`EventContext::excise`]: holds an excise record
    /// for `topic` and `key`, as [`send`](Self::send) holds a record.
    ///
    /// # Errors
    ///
    /// See [`send`](Self::send).
    fn excise(&self, topic: Topic, key: &str) -> Result<(), ErasedStateError>;

    /// See [`EventContext::commit`].
    async fn commit(&self) -> Result<(), ErasedStateError>;

    // Keyed-state vend methods — the FFI seam the bindings wrap. Each mints a
    // boxed erased handle
    // ([`DynValueState`]/[`DynMapState`]/[`DynSetState`]/[`DynDequeState`])
    // over the *same* typed `state(...)` path as the Rust API: the value
    // families recover the cell codec from the payload via [`ErasedStateCodec`]
    // (the blanket impl's `Self::Payload: ErasedStateCodec` bound restricts a
    // boxed context to the FFI payloads); the message families resolve through
    // the session's loader. Maps and sets always use `String` keys.
    //
    // Vending runs the access-time `verify_state_registration` check (an
    // unregistered or identity-mismatched name is a Permanent error), then
    // returns the bind-once handle. The scope check comes from the typed
    // cell interface that the handle wraps. The erased layer adds no check
    // of its own. Errors carry a two-way `{Permanent, Transient}`
    // category and never `Terminal` (see [`ErasedStateError`]).

    /// Vends the erased handle for the named single-value collection.
    ///
    /// # Errors
    ///
    /// Returns a Permanent error for an unregistered or identity-mismatched
    /// name.
    fn value_state(&self, name: &str) -> Result<BoxValueState<Self::Payload>, ErasedStateError>;

    /// Vends the erased handle for the named `String`-keyed map collection.
    ///
    /// # Errors
    ///
    /// See [`value_state`](Self::value_state).
    fn map_state(&self, name: &str) -> Result<BoxMapState<Self::Payload>, ErasedStateError>;

    /// Vends the erased handle for the named `String`-keyed set collection.
    ///
    /// # Errors
    ///
    /// See [`value_state`](Self::value_state).
    fn set_state(&self, name: &str) -> Result<BoxSetState, ErasedStateError>;

    /// Vends the erased handle for the named deque collection.
    ///
    /// # Errors
    ///
    /// See [`value_state`](Self::value_state).
    fn deque_state(&self, name: &str) -> Result<BoxDequeState<Self::Payload>, ErasedStateError>;

    /// Vends the erased handle for the named single-value Kafka-message
    /// collection — its item is the full [`ConsumerMessage`], resolved through
    /// the consumer's loader.
    ///
    /// # Errors
    ///
    /// See [`value_state`](Self::value_state).
    fn message_value_state(
        &self,
        name: &str,
    ) -> Result<BoxValueState<ConsumerMessage<Self::Payload>>, ErasedStateError>;

    /// Vends the erased handle for the named `String`-keyed map of Kafka
    /// messages.
    ///
    /// # Errors
    ///
    /// See [`value_state`](Self::value_state).
    fn message_map_state(
        &self,
        name: &str,
    ) -> Result<BoxMapState<ConsumerMessage<Self::Payload>>, ErasedStateError>;

    /// Vends the erased handle for the named deque of Kafka messages.
    ///
    /// # Errors
    ///
    /// See [`value_state`](Self::value_state).
    fn message_deque_state(
        &self,
        name: &str,
    ) -> Result<BoxDequeState<ConsumerMessage<Self::Payload>>, ErasedStateError>;
}

dyn_clone::clone_trait_object!(<P> DynEventContext<Payload = P>);

#[async_trait]
impl<C> DynEventContext for C
where
    C: EventContext + Send + Sync + 'static,
    C::Error: Error + Send + Sync + 'static,
    // The keyed-state value ops recover the codec from the payload, so the
    // erased seam exists only for payloads that map to one. Every FFI payload
    // does; this is also why `EventContext::boxed` carries the same bound.
    C::Payload: ErasedStateCodec,
{
    type Payload = C::Payload;

    async fn on_cancel(&self) {
        EventContext::on_cancel(self).await;
    }

    async fn schedule(
        &self,
        time: CompactDateTime,
        timer_type: TimerType,
    ) -> Result<(), BoxEventContextError> {
        EventContext::schedule(self, time, timer_type)
            .await
            .map_err(|e| Box::new(e) as BoxEventContextError)
    }

    async fn clear_and_schedule(
        &self,
        time: CompactDateTime,
        timer_type: TimerType,
    ) -> Result<(), BoxEventContextError> {
        EventContext::clear_and_schedule(self, time, timer_type)
            .await
            .map_err(|e| Box::new(e) as BoxEventContextError)
    }

    async fn unschedule(
        &self,
        time: CompactDateTime,
        timer_type: TimerType,
    ) -> Result<(), BoxEventContextError> {
        EventContext::unschedule(self, time, timer_type)
            .await
            .map_err(|e| Box::new(e) as BoxEventContextError)
    }

    async fn clear_scheduled(&self, timer_type: TimerType) -> Result<(), BoxEventContextError> {
        EventContext::clear_scheduled(self, timer_type)
            .await
            .map_err(|e| Box::new(e) as BoxEventContextError)
    }

    async fn scheduled(
        &self,
        timer_type: TimerType,
    ) -> Result<Vec<CompactDateTime>, BoxEventContextError> {
        EventContext::scheduled(self, timer_type)
            .await
            .map_err(|e| Box::new(e) as BoxEventContextError)
    }

    fn should_cancel(&self) -> bool {
        EventContext::should_cancel(self)
    }

    fn batch(
        &self,
        handle: &ErasedHandle,
        make: &mut dyn FnMut() -> Result<Box<dyn DynBatch>, ErasedBatchError>,
        access: &mut dyn for<'b> FnMut(&'b dyn DynBatch),
    ) -> Result<(), ErasedBatchError> {
        let session = self
            .state(Registered::new(LifecycleAccess))
            .map_err(|_| BatchAccessError::Terminated)?;
        handle.access(&session.attempt_view(), make, access)
    }

    async fn batch_async(
        &self,
        handle: &ErasedHandle,
        access: &mut (dyn for<'b> FnMut(&'b dyn DynBatch) + Send),
    ) -> Result<(), ErasedBatchError> {
        let session = self
            .state(Registered::new(LifecycleAccess))
            .map_err(|_| BatchAccessError::Terminated)?;
        handle.access_async(&session.attempt_view(), access).await
    }

    fn send(
        &self,
        topic: Topic,
        key: &str,
        payload: Self::Payload,
    ) -> Result<(), ErasedStateError> {
        EventContext::send(self, topic, key, payload)
            .map_err(|error| ErasedStateError::from_classified(&error))
    }

    fn excise(&self, topic: Topic, key: &str) -> Result<(), ErasedStateError> {
        EventContext::excise(self, topic, key)
            .map_err(|error| ErasedStateError::from_classified(&error))
    }

    async fn commit(&self) -> Result<(), ErasedStateError> {
        EventContext::commit(self)
            .await
            .map_err(|error| ErasedStateError::from_classified(&error))
    }

    fn value_state(&self, name: &str) -> Result<BoxValueState<Self::Payload>, ErasedStateError> {
        let handle = self
            .state(Registered::new(value_state::<
                <C::Payload as ErasedStateCodec>::Codec,
            >(name)))
            .map_err(|error| ErasedStateError::from_classified(&error))?;
        Ok(Box::new(Erased(handle)))
    }

    fn map_state(&self, name: &str) -> Result<BoxMapState<Self::Payload>, ErasedStateError> {
        let handle = self
            .state(Registered::new(map_state::<
                Utf8KeyCodec,
                <C::Payload as ErasedStateCodec>::Codec,
            >(name)))
            .map_err(|error| ErasedStateError::from_classified(&error))?;
        Ok(Box::new(Erased(handle)))
    }

    fn set_state(&self, name: &str) -> Result<BoxSetState, ErasedStateError> {
        let handle = self
            .state(Registered::new(set_state::<Utf8KeyCodec>(name)))
            .map_err(|error| ErasedStateError::from_classified(&error))?;
        Ok(Box::new(Erased(handle)))
    }

    fn deque_state(&self, name: &str) -> Result<BoxDequeState<Self::Payload>, ErasedStateError> {
        let handle = self
            .state(Registered::new(deque_state::<
                <C::Payload as ErasedStateCodec>::Codec,
            >(name)))
            .map_err(|error| ErasedStateError::from_classified(&error))?;
        Ok(Box::new(Erased(handle)))
    }

    fn message_value_state(
        &self,
        name: &str,
    ) -> Result<BoxValueState<ConsumerMessage<Self::Payload>>, ErasedStateError> {
        let handle = self
            .state(Registered::new(message_state::<
                <C::State as StateSession>::Loader,
            >(name)))
            .map_err(|error| ErasedStateError::from_classified(&error))?;
        Ok(Box::new(Erased(handle)))
    }

    fn message_map_state(
        &self,
        name: &str,
    ) -> Result<BoxMapState<ConsumerMessage<Self::Payload>>, ErasedStateError> {
        let handle = self
            .state(Registered::new(message_map_state::<
                Utf8KeyCodec,
                <C::State as StateSession>::Loader,
            >(name)))
            .map_err(|error| ErasedStateError::from_classified(&error))?;
        Ok(Box::new(Erased(handle)))
    }

    fn message_deque_state(
        &self,
        name: &str,
    ) -> Result<BoxDequeState<ConsumerMessage<Self::Payload>>, ErasedStateError> {
        let handle = self
            .state(Registered::new(message_deque_state::<
                <C::State as StateSession>::Loader,
            >(name)))
            .map_err(|error| ErasedStateError::from_classified(&error))?;
        Ok(Box::new(Erased(handle)))
    }
}
