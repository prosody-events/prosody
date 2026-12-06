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
//! attempt then waits up to the linger for other keys to join its lane. For
//! two or more members, Prosody makes a group object from the factory, merges
//! each member's object into it, and runs the same phases on it. A gathering
//! of one calls no factory, and its object flushes alone. When the group
//! fails, each member runs its own object alone, so the failure of one key
//! never fails another key. An attempt with failure demand, one that requests
//! a response, and one that waited in its key's queue never join. The time
//! that an attempt waits on a lane does not count against its handler
//! timeout.
//!
//! The leaf also holds the handler's sends and application timer calls in
//! Prosody's own batches, and flushes them at each mid-handler commit and at
//! the end of the attempt.
//!
//! # The end of an attempt
//!
//! When the handler returns success, Prosody ends the attempt in two phases:
//!
//! 1. Phase 1 runs these steps concurrently: it stages the keyed state, it
//!    calls [`Batch::pre_flush`] of each object that has a prepare, it calls
//!    [`Batch::flush`] of each other object, and it flushes the held sends and
//!    timer calls.
//! 2. Phase 2 runs only when every step of phase 1 succeeded. It calls `flush`
//!    of each prepared object, concurrently.
//!
//! Settle then makes the keyed state durable and commits the message. After
//! the commit, Prosody calls [`Batch::post_flush`] of each object. When the
//! handler or a step fails, Prosody calls [`Batch::abort`] of each object
//! whose flush did not return `Ok`, and the attempt fails. The most severe
//! category of the failures decides what happens next.
//!
//! A prepared object flushes only after keyed state staged and every other
//! prepare succeeded. This is not an atomic commit: a flush in phase 2 can
//! fail after another one landed.
//!
//! # Rules for the user
//!
//! Prosody cannot check these rules:
//!
//! - `flush` and `pre_flush` are idempotent. A retry, a redelivery, or a
//!   mid-handler `commit()` can call them again on the same work. A repeat
//!   must change nothing and succeed.
//! - A prepare is keyed by its work, so that a later prepare of the same work
//!   replaces an earlier one that did not commit. A prepare must also expire
//!   by itself, because a crash can leave it.
//! - `abort` releases only work that no flush finished. A failed flush can
//!   have landed, so `abort` must not undo committed work.
//! - `merge` only reads `other`. A merged object flushes and prepares the
//!   same work, under the same ids, as its members do alone.
//! - A factory that takes from a pool must leave a free resource beyond what
//!   the members hold. Otherwise the group factory waits for the flight
//!   clock, and each member flushes alone.
//! - Await all work that uses a batch before the handler returns. A guard that
//!   is alive when the handler returns fails the attempt.
//! - Do not use the event context inside a batch method.

use std::any::type_name;
use std::error::Error;
use std::fmt::{self, Debug, Formatter};
use std::future::{Ready, ready};
use std::marker::PhantomData;
use std::ops::{Deref, DerefMut};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::OwnedMappedMutexGuard;

use crate::error::ClassifyError;

mod attempt;
mod calls;
mod context;
mod effects;
mod entry;
mod error;
mod foreign;
mod hold;
mod lane;
mod set;
mod signal;
mod step;
mod table;
mod tables;
#[cfg(test)]
mod tests;

pub(crate) use attempt::{run, shares};
pub(crate) use calls::{abort, call, clear, end};
pub(crate) use context::Holding;
pub(crate) use effects::{Enqueue, Outbox, Record};
use entry::Entry;
pub use error::{
    ApplyError, AttemptError, BatchConfigurationError, BatchFailure, Cause, HoldError,
    HoldSendError, Method, MissingMethod, OpenError, PhaseFailure,
};
pub use foreign::{
    Foreign, ForeignDefinition, ForeignError, ForeignFactory, ForeignGuard, ForeignHandle, Methods,
};
pub(crate) use foreign::{handles as foreign_handles, set as foreign_set};
#[cfg(test)]
pub(crate) use hold::in_lane;
pub(crate) use hold::{HoldGate, Holds, RunGate, budget, lane_time, with_gate};
pub(crate) use lane::Lanes;
pub use set::DefinitionSet;
pub(crate) use set::{Layout, register};
pub use signal::Signal;
use table::Table;
pub(crate) use tables::Tables;

/// A user's batch object: the work of one key for one attempt. Prosody calls
/// only these methods.
pub trait Batch: Send + 'static {
    /// A failure. Its category decides retry or the mode's failure path.
    type Error: ClassifyError + Error + Send + Sync + 'static;

    /// Applies the work durably.
    fn flush(&mut self, signal: Signal<'_>)
    -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// Returns `true` when the object holds enough work to flush now. In a
    /// shared flush, the lane asks the group object after each merge from the
    /// second member on, and `true` closes the gathering at once. The lane
    /// calls it while it holds a lock, so it is fast, does no I/O, and changes
    /// nothing. The default is `false`.
    fn should_flush(&self) -> bool {
        false
    }

    /// Prepares the work, or votes. An error votes no. `None` has nothing to
    /// prepare, so `flush` runs in phase 1. The default is `None`.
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
    /// interior mutability is a logic error.
    fn merge(&mut self, other: &Self);
}

/// Makes one batch object at once. Each closure `Fn() -> B` is a factory.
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
/// A definition is not `Clone`, and `subscribe_with` takes it by value. So no
/// subscription can register one definition twice.
pub struct Definition<K>(K);

/// A factory that makes its object at once.
pub struct Now<F>(F);

/// A factory that opens its object.
pub struct Opens<F>(F);

/// A definition kind whose objects wait up to `linger` for other keys, and
/// share one flush.
pub struct Lingers<K> {
    kind: K,
    linger: Duration,
}

/// Proof that a subscription registered a definition whose factory makes its
/// object at once. Only `subscribe_with` makes it.
///
/// A handle names its factory type, because a factory can capture state, and
/// a handle without that type needs a trait object. A handler that stores a
/// handle names a factory struct or a `fn() -> B` factory.
pub struct Handle<F: Factory>(Arc<Table<Now<F>, F::Batch>>);

/// Proof that a subscription registered a definition whose factory opens its
/// object. Only `subscribe_with` makes it.
pub struct AsyncHandle<F: AsyncFactory>(Arc<Table<Opens<F>, F::Batch>>);

/// Exclusive access to the object of one attempt. It dereferences to the
/// object. Drop it before the handler returns and before a commit.
pub struct BatchGuard<'a, B> {
    object: Guard<B>,
    context: PhantomData<&'a ()>,
}

/// A locked slot that holds an object.
type Guard<B> = OwnedMappedMutexGuard<Option<B>, B>;

/// The success of an attempt: the handler's output, and the flushed batch
/// objects. After the source commits, the leaf calls `post_flush` of each
/// object. Any other end drops them.
pub struct Flushed<O, P> {
    output: O,
    objects: P,
}

/// A definition whose factory makes the object at once.
pub fn batch<F: Factory>(factory: F) -> Definition<Now<F>> {
    Definition(Now(factory))
}

/// A definition whose factory opens the object.
pub fn batch_async<F: AsyncFactory>(factory: F) -> Definition<Opens<F>> {
    Definition(Opens(factory))
}

impl<K: set::Kind<Batch: Merge>> Definition<K> {
    /// The longest wait of an attempt for other keys to join its flush. It
    /// exists only for a batch that implements [`Merge`], and it is at most
    /// the lane limit. With a linger of zero, an attempt shares only with
    /// attempts that join before the lane task takes the gathering.
    #[must_use]
    pub fn linger(self, linger: Duration) -> Definition<Lingers<K>> {
        Definition(Lingers {
            kind: self.0,
            linger,
        })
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
    pub(crate) fn get<'a>(&self, holds: &Holds<'_>) -> Result<BatchGuard<'a, F::Batch>, HoldError> {
        self.0.get(holds).map(BatchGuard::new)
    }
}

impl<F: AsyncFactory> AsyncHandle<F> {
    /// The attempt's object.
    pub(crate) async fn open<'a>(
        &self,
        holds: &Holds<'_>,
    ) -> Result<BatchGuard<'a, F::Batch>, OpenError<<F::Batch as Batch>::Error>> {
        self.0.open(holds).await.map(BatchGuard::new)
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

#[cfg(test)]
impl<O: Default, P: Default> Default for Flushed<O, P> {
    fn default() -> Self {
        Self::new(O::default(), P::default())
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
