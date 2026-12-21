//! Batch objects: work that a handler collects for another system, and that
//! Prosody flushes once for many events.
//!
//! Use a batch object when each event needs a write to another system, and
//! that system takes many writes in one request. Examples are a bulk index
//! request, a multi-row insert, and one database transaction for many rows.
//! The object holds the work of one key for one attempt. Prosody flushes it
//! once, before it commits the source.
//!
//! # Use
//!
//! 1. Write a type that implements [`Batch`]. Its [`flush`](Batch::flush) makes
//!    the work durable. A retry can flush the same work again, so make the
//!    flush idempotent. Take the ids of the work from the messages, in the
//!    handler.
//! 2. Make a [`Definition`] with [`batch`] for a [`Factory`] that makes an
//!    object without I/O, or with [`batch_async`] for an [`AsyncFactory`]. Give
//!    it to `subscribe_with`, which builds the handler from one [`Handle`] or
//!    [`AsyncHandle`] for each definition.
//! 3. In the handler, call
//!    [`EventContext::batch`](crate::consumer::event_context::EventContext::batch)
//!    with a closure, or
//!    [`EventContext::batch_async`](crate::consumer::event_context::EventContext::batch_async)
//!    with an async closure. The closure gets the object of the current
//!    attempt, and the object never leaves it. The first access in an attempt
//!    makes the object. Later accesses get the same object.
//!
//! The example below is a bulk indexer. [`AsyncFactory`] shows a database
//! transaction for each attempt, and [`Batch::pre_flush`] shows a
//! transaction that stays open between the two phases.
#![doc = include_str!("doc/bulk.md")]
//! # Limits and group flushes
//!
//! Give a definition a [`max_size`](Definition::max_size) in the unit of
//! [`Measure::size`], a [`max_messages`](Definition::max_messages), or both.
//! The first limit that an object reaches ends its key run. No group flush
//! goes past either limit.
//!
//! A batch that implements [`Merge`] can flush in a group with the attempts
//! of other keys. Give its definition a [`max_wait`](Definition::max_wait):
//! an attempt then waits up to that time for other keys to join its group.
//! For two or more members, Prosody makes a group object from the factory.
//! It merges the object of each member into it, and flushes the group object
//! once. A group with one member calls no factory, and the object of that
//! member flushes alone.
//!
//! When the group fails, each member flushes its own object alone. The
//! failure of one key never fails another key. An attempt with failure
//! demand never joins a group. The wait for a group is part of the phases at
//! the end of an attempt, so it never counts as handler time.
//!
//! # Commits and key runs
//!
//! A `commit()` flushes the current object of each definition, and the
//! object retires. It waits for [`Batch::post_flush`] after the source
//! commits. The next access makes a fresh object. In an attempt that
//! succeeds, Prosody flushes each object once.
//!
//! A retired object keeps what it holds until the end of the attempt, so an
//! attempt that commits k times holds k + 1 objects of a definition. Release
//! a scarce resource, such as a pooled connection, in `flush`. When the
//! attempt fails after a commit, its retired objects drop. They get neither
//! `post_flush` nor [`Batch::abort`].
//!
//! A key run holds the queued messages and excise records of one key. A
//! timer is never part of a run. In a run, one object collects the work of
//! each call, and the flush covers the whole run. See
//! [Key runs](https://github.com/prosody-events/prosody/blob/main/CONFIGURATION.md#key-runs).
//! A `context.commit()` and a collection `commit()` both flush the current
//! state, with the work of each earlier call of the run. A
//! `context.commit()` in a call also completes the records of the earlier
//! calls. A later failure of the run then does not process them again. A
//! collection `commit()` completes no record.
//!
//! Prosody holds the handler's sends, excises, and application timer calls in
//! its own batches. It flushes them at each commit and at the end of the
//! attempt. It holds the response to a request in the same way. A message
//! that requests a response can be at any position in a run. Prosody sends
//! the response concurrently with the held sends of the flush. It sends each
//! response at least once.
//!
//! # The end of an attempt
//!
//! When the handler returns success, Prosody ends the attempt in two phases:
//!
//! 1. Phase 1 runs these steps concurrently:
//!    - It stages the keyed state.
//!    - It calls [`Batch::pre_flush`] of each object that has a pre-flush.
//!    - It calls [`Batch::flush`] of each other object.
//!    - It flushes the held sends, excises, timer calls, and answers.
//! 2. Phase 2 runs only when every step of phase 1 succeeds. It calls `flush`
//!    of each object that ran its pre-flush, concurrently.
//!
//! Settle then makes the keyed state durable and commits the source. After
//! the commit, Prosody calls [`Batch::post_flush`] of each object that
//! flushed. When the handler or a step fails, Prosody calls [`Batch::abort`]
//! of each object whose flush did not return `Ok`, and the attempt fails. The
//! most severe category of the failures decides what happens next.
//!
//! An object with a pre-flush flushes only after Prosody stages the keyed
//! state and every other pre-flush succeeds. This is not an atomic commit: a
//! flush in phase 2 can fail after another flush succeeded.
//!
//! Language clients use the [`erased`] module.

use std::any::type_name;
use std::error::Error;
use std::fmt::{self, Debug, Formatter};
use std::future::{Ready, ready};
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use crate::error::ClassifyError;

mod access;
mod attempt;
mod calls;
mod context;
mod entry;
pub mod erased;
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

pub use access::AsyncAccess;
pub(crate) use access::holds_object;
pub(crate) use attempt::{attempt, may_join};
pub(crate) use calls::{CallDiscarded, abort_run, clear_run, discard_call, end_run, run_call};
pub(crate) use context::HoldingContext;
use entry::Entry;
pub(crate) use erased::{handles as erased_handles, set as erased_set};
pub use error::{
    AttemptError, BatchAccessError, BatchAsyncError, BatchConfigurationError, BatchFailure, Cause,
    FlushError, Method, MissingMethod, PhaseFailure, SendError,
};
pub(crate) use gate::{
    Access, AttemptGate, AttemptView, CallScope, CommitKind, EarlierCalls, Emptied, HandleScope,
    RunView, phase_start, with_run_view,
};
pub use held::CallLimitError;
#[cfg(test)]
pub(crate) use held::check_call;
pub(crate) use held::{Answer, EnqueueError, Outbox, Record, Sends, Unsent, Weight, hold_answer};
use limit::{Limit, MemberSize};
pub(crate) use merge::Mergers;
pub use set::DefinitionSet;
pub(crate) use set::{BatchSettings, MAX_GROUP_CAPACITY, register};
pub use signal::CancelSignal;
#[cfg(test)]
pub(crate) use signal::Canceller;
use table::Table;
pub(crate) use tables::Tables;

/// A user's batch object: the work of one key for one attempt. Prosody calls
/// only these methods. Do not use the event context inside a method.
pub trait Batch: Send + 'static {
    /// A failure. Its category decides retry or the mode's failure path.
    type Error: ClassifyError + Error + Send + Sync + 'static;

    /// Makes the work durable. A retry, a redelivery, or the fallback after a
    /// failed group can call it again on the same work. A repeat must change
    /// nothing and succeed.
    fn flush(
        &mut self,
        cancel: CancelSignal<'_>,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// Makes the work ready for phase 2. An error rejects the pre-flush.
    /// `None` has nothing to do before the flush, so `flush` runs in phase 1.
    /// The default is `None`.
    ///
    /// Use a pre-flush only when two facts are true. A flush is expensive,
    /// or other systems see it before you can undo it. And a first step
    /// exists that expires by itself. Otherwise use `flush` alone. Other
    /// shapes that fit:
    ///
    /// - A payment authorization, then its capture.
    /// - An inventory or seat hold with a time limit, then its confirmation.
    /// - A draft, then its publication.
    /// - An object that you stage under an expiry rule, then publish, when the
    ///   publication starts work in other systems.
    ///
    /// Postgres `PREPARE TRANSACTION` does not expire by itself, so it is not
    /// a pre-flush.
    ///
    /// A repeat must change nothing and succeed, as for `flush`. Key a
    /// pre-flush by its work. It then replaces an earlier pre-flush of the
    /// same work that did not flush. A pre-flush must expire by itself,
    /// because a crash can leave it.
    #[doc = include_str!("doc/pre_flush.md")]
    fn pre_flush(
        &mut self,
        _cancel: CancelSignal<'_>,
    ) -> Option<impl Future<Output = Result<(), Self::Error>> + Send> {
        None::<Ready<Result<(), Self::Error>>>
    }

    /// Runs after the source commits, for each object that flushed in an
    /// attempt that succeeded. It is best-effort: Prosody logs an error and
    /// changes nothing else. The default does nothing.
    fn post_flush(self) -> impl Future<Output = Result<(), Self::Error>> + Send
    where
        Self: Sized,
    {
        ready(Ok(()))
    }

    /// Releases the work of a failed attempt. It is best-effort: Prosody logs
    /// an error and changes nothing else. The default does nothing.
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

/// A batch whose objects give the size of their work. A definition of such a
/// batch can have a [`max_size`](Definition::max_size).
pub trait Measure: Batch {
    /// The size of the object's work, in the unit of `max_size`, such as rows
    /// or bytes. Prosody reads it after each call of a run, and once when the
    /// object joins a group. Keep it fast, with no I/O.
    fn size(&self) -> usize;
}

/// A batch whose objects from the attempts of several keys can flush in a
/// group. A definition of such a batch can have a
/// [`max_wait`](Definition::max_wait).
pub trait Merge: Batch {
    /// Adds the work of `other` to `self`, like `Vec::extend_from_slice`.
    /// Copy its work, and do not share it. A change to `other` through
    /// interior mutability is a logic error. The merged object flushes the
    /// same work, under the same ids, as its members do alone.
    fn merge(&mut self, other: &Self);
}

/// Makes one batch object without waiting. Each closure `Fn() -> B` is a
/// factory.
pub trait Factory: Send + Sync + 'static {
    /// The batch type.
    type Batch: Batch;

    /// Makes an empty object.
    fn make(&self) -> Self::Batch;
}

/// Makes one batch object with I/O, for example a database transaction. Each
/// closure `Fn() -> impl Future<Output = Result<B, B::Error>>` is a factory.
#[doc = include_str!("doc/transaction.md")]
pub trait AsyncFactory: Send + Sync + 'static {
    /// The batch type.
    type Batch: Batch;

    /// Makes an object.
    fn make(
        &self,
    ) -> impl Future<Output = Result<Self::Batch, <Self::Batch as Batch>::Error>> + Send;
}

/// A batch definition: the factory of one batch type, and its limits. Give
/// it to `subscribe_with`, which gives its handle to the handler that it
/// builds.
///
/// A definition is not `Clone`, and `subscribe_with` takes it by value. A
/// subscription cannot register one definition twice.
pub struct Definition<K: set::Kind> {
    kind: K,
    limit: Limit<K::Batch>,
}

/// A definition kind whose factory implements [`Factory`].
pub struct FromFactory<F>(F);

/// A definition kind whose factory implements [`AsyncFactory`].
pub struct FromAsyncFactory<F>(F);

/// A definition kind whose objects flush in groups. Each attempt waits up to
/// `max_wait` for other keys to join its group.
pub struct Grouped<K> {
    kind: K,
    max_wait: Duration,
}

/// Proof that a subscription registered a definition whose factory makes its
/// object without waiting. Only `subscribe_with` makes it.
///
/// A handle names its factory type, because a factory can capture state. A
/// handle without the type needs a trait object. A handler that stores a
/// handle names a factory struct or a `fn() -> B` factory.
pub struct Handle<F: Factory>(Arc<Table<FromFactory<F>, F::Batch>>);

/// Proof that a subscription registered a definition whose factory makes its
/// object with I/O. Only `subscribe_with` makes it.
pub struct AsyncHandle<F: AsyncFactory>(Arc<Table<FromAsyncFactory<F>, F::Batch>>);

/// The success of an attempt: the handler's output, and the flushed batch
/// objects. After the source commits, the leaf calls `post_flush` of each
/// object. Any other end drops them.
#[cfg_attr(test, derive(Default))]
pub struct Flushed<O, P> {
    output: O,
    objects: P,
}

/// A definition whose factory makes the object without waiting.
pub fn batch<F: Factory>(factory: F) -> Definition<FromFactory<F>> {
    Definition::new(FromFactory(factory))
}

/// A definition whose factory makes the object with I/O.
pub fn batch_async<F: AsyncFactory>(factory: F) -> Definition<FromAsyncFactory<F>> {
    Definition::new(FromAsyncFactory(factory))
}

impl<K: set::Kind> Definition<K> {
    /// A definition of `kind` without a limit.
    fn new(kind: K) -> Self {
        Self {
            kind,
            limit: Limit::default(),
        }
    }

    /// The most messages in one object. A run of a key ends after the call
    /// that brings an object to this count. A group never holds more
    /// messages than this count, and an object at the count flushes alone.
    /// An object counts each call of a run from the call that made it, and
    /// one message for a single event.
    #[must_use]
    pub fn max_messages(self, messages: NonZeroUsize) -> Self {
        Self {
            limit: self.limit.with_messages(messages),
            ..self
        }
    }
}

impl<K: set::Kind<Batch: Measure>> Definition<K> {
    /// The largest size of one object, in the unit of [`Measure::size`]. A run
    /// of a key ends after the first call that leaves an object at this size
    /// or above. A group never goes past this size, and an object at the size
    /// flushes alone.
    #[must_use]
    pub fn max_size(self, size: NonZeroUsize) -> Self {
        Self {
            limit: self.limit.with_size(size),
            ..self
        }
    }
}

impl<K: set::Source<Batch: Merge>> Definition<K> {
    /// The longest wait of an attempt for other keys to join its group. It
    /// exists only for a batch that implements [`Merge`], and it is at most
    /// the flush budget. With a `max_wait` of zero, an attempt joins only the
    /// attempts that come before Prosody forms the group. A `max_wait` needs
    /// `max_concurrency` and `max_uncommitted` of at least 4. The flush
    /// budget is a quarter of the smaller of two values: `PROSODY_TIMEOUT`,
    /// and `PROSODY_STALL_THRESHOLD` less `PROSODY_TIMEOUT`.
    ///
    /// A factory that takes from a pool must leave a free resource beyond what
    /// the members hold. Otherwise the group factory waits until the flush
    /// budget ends, and each member flushes alone.
    #[must_use]
    pub fn max_wait(self, max_wait: Duration) -> Definition<Grouped<K>> {
        let Self { kind, limit } = self;
        Definition {
            kind: Grouped { kind, max_wait },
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

    fn make(&self) -> impl Future<Output = Result<B, B::Error>> + Send {
        self()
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

impl<O, P> Flushed<O, P> {
    fn new(output: O, objects: P) -> Self {
        Self { output, objects }
    }

    /// The handler's output and the flushed objects.
    pub(crate) fn into_parts(self) -> (O, P) {
        (self.output, self.objects)
    }
}
