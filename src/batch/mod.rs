//! Batch objects: the user's own work of one key for one attempt.
//!
//! A batch object holds work that a handler gives to another system: rows to
//! insert, request lines, or an open database transaction. A [`Definition`]
//! tells Prosody how to make the object. The subscription registers each
//! definition with `subscribe_with`, which builds the handler from one
//! [`Handle`] or [`AsyncHandle`] for each. In the handler,
//! [`EventContext::batch`](crate::consumer::event_context::EventContext::batch)
//! returns the object of the current attempt. Prosody makes the object at the
//! first access in the attempt. Later accesses return the same object.
//!
//! A batch that implements [`Merge`] can share one flush with the attempts of
//! other keys. Give its definition a [`linger`](Definition::linger): an
//! attempt then waits up to the linger for other keys to join its merger.
//! For two or more members, Prosody makes a group object from the factory.
//! It merges each member's object into it and runs the same phases on it. A
//! merger with one member calls no factory, and the object of that member
//! flushes alone.
//!
//! When the group fails, each member runs its own object alone. The failure
//! of one key never fails another key. An attempt with failure demand never
//! joins a group, and neither does an attempt that requests a result. The
//! wait in a merger is part of the phases at the end of an attempt, so it
//! never counts as handler time.
//!
//! Give a definition a [`limit`](Definition::limit) to end runs and close
//! shared flushes by [`Batch::size`].
//!
//! The leaf handler also holds the handler's sends and application timer
//! calls in Prosody's own batches. It flushes them at each `commit()` and at
//! the end of the attempt.
//!
//! # The end of an attempt
//!
//! When the handler returns success, Prosody ends the attempt in two phases:
//!
//! 1. Phase 1 runs these steps concurrently:
//!    - It stages the keyed state.
//!    - It calls [`Batch::pre_flush`] of each object that has a prepare.
//!    - It calls [`Batch::flush`] of each other object.
//!    - It flushes the held sends and timer calls.
//! 2. Phase 2 runs only when every step of phase 1 succeeds. It calls `flush`
//!    of each prepared object, concurrently.
//!
//! Settle then makes the keyed state durable and commits the message. After
//! the commit, Prosody calls [`Batch::post_flush`] of each object. When the
//! handler or a step fails, Prosody calls [`Batch::abort`] of each object
//! whose flush did not return `Ok`, and the attempt fails. The most severe
//! category of the failures decides what happens next.
//!
//! A prepared object flushes only after Prosody stages the keyed state and
//! every other prepare succeeds. This is not an atomic commit: a flush in
//! phase 2 can fail after another flush succeeded.

use std::any::type_name;
use std::error::Error;
use std::fmt::{self, Debug, Formatter};
use std::future::{Ready, ready};
use std::marker::PhantomData;
use std::num::NonZeroUsize;
use std::ops::{Deref, DerefMut};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::OwnedMappedMutexGuard;

use crate::error::ClassifyError;

mod attempt;
mod calls;
mod context;
mod entry;
mod erased;
mod error;
mod gate;
mod held;
mod limit;
mod merge;
mod method;
mod set;
mod signal;
mod table;
mod tables;
#[cfg(test)]
pub(crate) mod tests;

pub(crate) use attempt::{attempt, may_share};
pub(crate) use calls::{abort_run, clear_run, end_run, run_call};
pub(crate) use context::HoldingContext;
use entry::Entry;
pub use erased::{
    BatchMethods, ErasedBatch, ErasedBatchError, ErasedDefinition, ErasedFactory, ErasedGuard,
    ErasedHandle,
};
pub(crate) use erased::{handles as erased_handles, set as erased_set};
pub use error::{
    AttemptError, BatchAccessError, BatchConfigurationError, BatchFailure, BatchOpenError, Cause,
    FlushError, Method, MissingMethod, PhaseFailure, SendError,
};
pub(crate) use gate::{
    Access, AttemptGate, AttemptView, CallScope, EarlierCalls, Emptied, HandleScope, RunView,
    phase_start, with_run_view,
};
pub(crate) use held::{EnqueueError, Outbox, Record};
use limit::{Limit, MemberSize};
pub(crate) use merge::Mergers;
pub use set::DefinitionSet;
pub(crate) use set::{BatchSettings, MAX_PLACES, register};
pub use signal::Signal;
use table::Table;
pub(crate) use tables::Tables;

/// A user's batch object: the work of one key for one attempt. Prosody calls
/// only these methods. Do not use the event context inside a method.
pub trait Batch: Send + 'static {
    /// A failure. Its category decides retry or the mode's failure path.
    type Error: ClassifyError + Error + Send + Sync + 'static;

    /// Applies the work durably. A retry, a redelivery, or `commit()` can call
    /// it again on the same work. A repeat must change nothing and succeed.
    fn flush(&mut self, signal: Signal<'_>)
    -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// The size of the object's work, in the unit of its definition's
    /// [`limit`](Definition::limit), such as rows or bytes. Prosody reads it
    /// only for a definition with a limit. It reads it after each call of a
    /// run, and once when the object joins a merger. Keep it fast, with no
    /// I/O. The default is `None`. `None` counts messages: one for each call
    /// of a run, or one for the object of one event.
    fn size(&self) -> Option<usize> {
        None
    }

    /// Prepares the work for phase 2. An error rejects the prepare. `None` has
    /// nothing to prepare, so `flush` runs in phase 1. The default is `None`.
    ///
    /// A repeat must change nothing and succeed, as for `flush`. Key a prepare
    /// by its work. It then replaces an earlier prepare of the same work that
    /// did not commit. A prepare must expire by itself, because a crash can
    /// leave it.
    fn pre_flush(
        &mut self,
        _signal: Signal<'_>,
    ) -> Option<impl Future<Output = Result<(), Self::Error>> + Send> {
        None::<Ready<Result<(), Self::Error>>>
    }

    /// Runs after the source commits. Prosody logs an error and changes
    /// nothing else. The default does nothing.
    fn post_flush(self) -> impl Future<Output = Result<(), Self::Error>> + Send
    where
        Self: Sized,
    {
        ready(Ok(()))
    }

    /// Releases the work of a failed attempt. Prosody logs an error and
    /// changes nothing else. The default does nothing.
    ///
    /// Release only work that no flush finished. A failed flush can have
    /// succeeded in part, so do not undo committed work.
    fn abort(self) -> impl Future<Output = Result<(), Self::Error>> + Send
    where
        Self: Sized,
    {
        ready(Ok(()))
    }
}

/// A batch whose objects from the attempts of several keys can share one
/// flush. A definition of such a batch can [`linger`](Definition::linger).
pub trait Merge: Batch {
    /// Adds the work of `other` to `self`, like `Vec::extend_from_slice`.
    /// Copy its work, and do not share it. A change to `other` through
    /// interior mutability is a logic error. The merged object flushes and
    /// prepares the same work, under the same ids, as its members do alone.
    fn merge(&mut self, other: &Self);
}

/// Makes one batch object without waiting. Each closure `Fn() -> B` is a factory.
pub trait Factory: Send + Sync + 'static {
    /// The batch type.
    type Batch: Batch;

    /// Makes an empty object.
    fn make(&self) -> Self::Batch;
}

/// Opens one batch object, for example a database transaction. Each closure
/// `Fn() -> impl Future<Output = Result<B, B::Error>>` is a factory.
pub trait AsyncFactory: Send + Sync + 'static {
    /// The batch type.
    type Batch: Batch;

    /// Opens an object.
    fn open(
        &self,
    ) -> impl Future<Output = Result<Self::Batch, <Self::Batch as Batch>::Error>> + Send;
}

/// A batch definition: the factory of one batch type. Give it to
/// `subscribe_with`, which gives its handle to the handler that it builds.
///
/// A definition is not `Clone`, and `subscribe_with` takes it by value. A
/// subscription cannot register one definition twice.
pub struct Definition<K> {
    kind: K,
    limit: Limit,
}

/// A factory that makes its object without waiting.
pub struct Made<F>(F);

/// A factory that opens its object.
pub struct Opened<F>(F);

/// A definition kind whose objects wait up to `linger` for other keys, and
/// share one flush.
pub struct Shared<K> {
    kind: K,
    linger: Duration,
}

/// Proof that a subscription registered a definition whose factory makes its
/// object without waiting. Only `subscribe_with` makes it.
///
/// A handle names its factory type, because a factory can capture state. A
/// handle without the type needs a trait object. A handler that stores a
/// handle names a factory struct or a `fn() -> B` factory.
pub struct Handle<F: Factory>(Arc<Table<Made<F>, F::Batch>>);

/// Proof that a subscription registered a definition whose factory opens its
/// object. Only `subscribe_with` makes it.
pub struct AsyncHandle<F: AsyncFactory>(Arc<Table<Opened<F>, F::Batch>>);

/// Exclusive access to the object of one attempt. It dereferences to the
/// object. Drop it before the handler returns and before a commit: a live
/// guard fails the attempt.
pub struct BatchGuard<'a, B> {
    object: Guard<B>,
    context: PhantomData<&'a ()>,
}

/// A locked slot that holds an object.
type Guard<B> = OwnedMappedMutexGuard<Option<B>, B>;

/// The success of an attempt: the handler's output, and the flushed batch
/// objects. After the source commits, the leaf calls `post_flush` of each
/// object. Any other end drops them.
#[cfg_attr(test, derive(Default))]
pub struct Flushed<O, P> {
    output: O,
    objects: P,
}

/// A definition whose factory makes the object without waiting.
pub fn batch<F: Factory>(factory: F) -> Definition<Made<F>> {
    Definition::new(Made(factory))
}

/// A definition whose factory opens the object.
pub fn batch_async<F: AsyncFactory>(factory: F) -> Definition<Opened<F>> {
    Definition::new(Opened(factory))
}

impl<K> Definition<K> {
    /// A definition of `kind` without a limit.
    fn new(kind: K) -> Self {
        Self {
            kind,
            limit: Limit::default(),
        }
    }

    /// A size that ends a run and closes a shared flush, in the unit of
    /// [`Batch::size`]. A run of a key ends after the first call that leaves
    /// an object with work at the limit or above. A merger never merges a
    /// group past the limit, and an object at the limit flushes alone.
    #[must_use]
    pub fn limit(self, limit: NonZeroUsize) -> Self {
        Self {
            limit: Limit(Some(limit)),
            ..self
        }
    }
}

impl<K: set::Kind<Batch: Merge>> Definition<K> {
    /// The longest wait of an attempt for other keys to join its flush. It
    /// exists only for a batch that implements [`Merge`], and it is at most
    /// the flush budget. With a linger of zero, an attempt shares only with
    /// attempts that join before the merger forms the group. A linger
    /// needs `max_concurrency` and `max_uncommitted` of at least 4. The flush
    /// budget is a quarter of the smaller of two values: `PROSODY_TIMEOUT`,
    /// and `PROSODY_STALL_THRESHOLD` less `PROSODY_TIMEOUT`.
    ///
    /// A factory that takes from a pool must leave a free resource beyond what
    /// the members hold. Otherwise the group factory waits until the flush
    /// budget ends, and each member flushes alone.
    #[must_use]
    pub fn linger(self, linger: Duration) -> Definition<Shared<K>> {
        let Self { kind, limit } = self;
        Definition {
            kind: Shared { kind, linger },
            limit,
        }
    }
}

impl<F, B> Factory for F
where
    F: Fn() -> B + Send + Sync + 'static,
    B: Batch,
{
    type Batch = B;

    fn make(&self) -> B {
        self()
    }
}

impl<F, O, B> AsyncFactory for F
where
    F: Fn() -> O + Send + Sync + 'static,
    O: Future<Output = Result<B, B::Error>> + Send,
    B: Batch,
{
    type Batch = B;

    fn open(&self) -> impl Future<Output = Result<B, B::Error>> + Send {
        self()
    }
}

impl<F: Factory> Handle<F> {
    /// The attempt's object.
    pub(crate) fn get<'a>(
        &self,
        view: &AttemptView<'_>,
    ) -> Result<BatchGuard<'a, F::Batch>, BatchAccessError> {
        self.0.get(view).map(BatchGuard::new)
    }
}

impl<F: AsyncFactory> AsyncHandle<F> {
    /// The attempt's object.
    pub(crate) async fn open<'a>(
        &self,
        view: &AttemptView<'_>,
    ) -> Result<BatchGuard<'a, F::Batch>, BatchOpenError<<F::Batch as Batch>::Error>> {
        self.0.open(view).await.map(BatchGuard::new)
    }
}

impl<F: Factory> Clone for Handle<F> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

impl<F: AsyncFactory> Clone for AsyncHandle<F> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

impl<F: Factory> Debug for Handle<F> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Handle")
            .field(&type_name::<F::Batch>())
            .finish()
    }
}

impl<F: AsyncFactory> Debug for AsyncHandle<F> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_tuple("AsyncHandle")
            .field(&type_name::<F::Batch>())
            .finish()
    }
}

impl<B> BatchGuard<'_, B> {
    fn new(object: Guard<B>) -> Self {
        Self {
            object,
            context: PhantomData,
        }
    }
}

impl<B> Deref for BatchGuard<'_, B> {
    type Target = B;

    fn deref(&self) -> &B {
        &self.object
    }
}

impl<B> DerefMut for BatchGuard<'_, B> {
    fn deref_mut(&mut self) -> &mut B {
        &mut self.object
    }
}

impl<B> Debug for BatchGuard<'_, B> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_tuple("BatchGuard")
            .field(&type_name::<B>())
            .finish()
    }
}

impl<O, P> Flushed<O, P> {
    fn new(output: O, objects: P) -> Self {
        Self { output, objects }
    }

    /// The handler's output.
    pub(crate) fn output(&self) -> &O {
        &self.output
    }

    /// The handler's output and the flushed objects.
    pub(crate) fn into_parts(self) -> (O, P) {
        (self.output, self.objects)
    }
}
