//! The batch objects of the language clients.
//!
//! A language client puts each of its batch objects behind [`DynBatch`], and
//! each factory behind [`DynFactory`]. An [`ErasedDefinition`] gives the
//! factory, a name, and the limits. The client's `subscribe_with` registers
//! the definitions and gives one [`ErasedHandle`] for each. The handler gives
//! a handle to `DynEventContext::batch`, which returns an [`ErasedLease`] for
//! one scope of the client.
//!
//! Prosody wraps each client object in one batch type, [`ClientBatch`], so a
//! client object gets the same phases, groups, and runs as a Rust batch
//! object. Every call into client code returns a future. This module and the
//! erased context are the only places where batches use runtime dispatch.

mod definition;
mod lease;

#[cfg(test)]
pub(crate) use definition::ErasedSet;
pub use definition::{ErasedDefinition, ErasedHandle};
pub(crate) use definition::{handles, set};
pub use lease::ErasedLease;

use super::error::MissingMethod;
use super::limit::SizeRead;
use super::method::{Scope, end_object};
use super::signal::Canceller;
use super::{Batch, BatchAccessError, CancelSignal, Merge};
use crate::consumer::event_context::ErasedCategory;
use crate::error::{ClassifyError, ErrorCategory, RetryAlert, log_at};
use futures::FutureExt;
use futures::future::{BoxFuture, OptionFuture};
use std::any::Any;
use std::error::Error;
use std::ops::BitOr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use thiserror::Error;
use tokio::runtime::Handle;
use tokio::select;
use tokio::task::JoinError;

/// One batch object of a language client. The object stays in its own
/// runtime, and Rust holds only a reference to it.
///
/// Prosody calls a method only when [`DynBatch::methods`] says that the
/// object has it. Each method returns the client's error with its category.
///
/// Prosody calls no method under one of its locks, and it holds no lock
/// while a returned future runs. Each method can therefore take the
/// interpreter lock of the client, such as the Python GIL or the Ruby VM
/// lock. Only [`methods`](Self::methods) must not: it runs on a Prosody
/// thread, and it must return at once.
pub trait DynBatch: Any + Send + Sync {
    /// The methods that the object has. Prosody reads them once, when the
    /// factory returns the object, on any thread. Return the set that the
    /// binding recorded, and run no client code.
    fn methods(&self) -> BatchMethods;

    /// Makes the work durable, as [`Batch::flush`] does.
    fn flush<'a>(&'a self, cancel: CancelSignal<'a>)
    -> BoxFuture<'a, Result<(), ErasedBatchError>>;

    /// Makes the work ready for phase 2, as [`Batch::pre_flush`] does. An
    /// error rejects the pre-flush.
    fn pre_flush<'a>(
        &'a self,
        cancel: CancelSignal<'a>,
    ) -> BoxFuture<'a, Result<(), ErasedBatchError>>;

    /// The size of the object's work, in the unit of the definition's
    /// `max_size`. Prosody reads it after each handler call of a run, and
    /// once when the object joins a group. The future keeps its own
    /// reference to the object. A failed read counts the object as full. The
    /// object then flushes alone, and its run ends.
    fn size(&self) -> BoxFuture<'static, Result<usize, ErasedBatchError>>;

    /// Adds the work of `other` to this group object, as [`Merge::merge`]
    /// does. `other` is always an object of the same definition, so its
    /// downcast through `&dyn Any` succeeds. The first step of the group
    /// merges each member, one after another.
    ///
    /// # Errors
    ///
    /// A failed merge fails the group, and each member then runs alone.
    fn merge<'a>(&'a self, other: &'a dyn DynBatch) -> BoxFuture<'a, Result<(), ErasedBatchError>>;

    /// Runs after the source commits, as [`Batch::post_flush`] does.
    fn post_flush(&self) -> BoxFuture<'static, Result<(), ErasedBatchError>>;

    /// Releases the work that no successful flush covers. The future keeps its
    /// own reference to the object. Prosody runs it on its own task, so the
    /// call runs to its end.
    ///
    /// Prosody calls it at most once for each object, and never after a
    /// flush that covers the object's work returned `Ok`. A failed attempt
    /// calls it.
    ///
    /// A new object, each lease, and each pre-flush mark the object as
    /// holding work that no such flush covers. A successful flush and an
    /// abort clear the mark. When the last holder drops a marked object,
    /// Prosody calls its abort on a detached task, best-effort.
    fn abort(&self) -> BoxFuture<'static, Result<(), ErasedBatchError>>;
}

/// The factory of a client batch definition.
pub trait DynFactory: Send + Sync + 'static {
    /// Makes one object: the group object of a group flush, or the object of
    /// the first lease in an attempt. Prosody runs the future to its end on
    /// its own task, in the span of the caller. When no lease waits for the
    /// object any more, Prosody ends it by the rule of [`DynBatch::abort`].
    /// Give each make a timeout of its own, such as a connect timeout. A make
    /// that never returns keeps its task until shutdown.
    fn make(&self) -> BoxFuture<'static, Result<Box<dyn DynBatch>, ErasedBatchError>>;
}

/// The set of methods that a client object has. Join methods with `|`.
///
/// An object serves a definition only when it has `flush`. It also needs
/// `merge` when the definition has a `max_wait`, and `size` when the
/// definition has a `max_size`. Without `pre_flush`, the object flushes in
/// phase 1. Without `abort` or `post_flush`, that step does nothing.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct BatchMethods(u8);

/// A client batch object, as a Rust batch. It calls the client's `abort` by
/// the rule of [`DynBatch::abort`]. Only a group merges it. It stays `pub`,
/// because the sealed definition traits name it in an associated type.
#[doc(hidden)]
pub struct ClientBatch {
    held: Arc<ClientObject>,
    /// The members that merged into this group object. A group holds each
    /// member until the group ends, because the group flush can still cover
    /// the member's work.
    merged: Vec<Arc<ClientObject>>,
    /// The members, from the start of `merged`, whose work the client object
    /// holds. The group's first step merges the rest through the client.
    applied: usize,
}

/// One client object, and whether its drop must run an abort, by the rule of
/// [`DynBatch::abort`]. The drop spawns the abort on the runtime of its
/// origin, so it also runs when the object drops on a thread of the client.
struct ClientObject {
    object: Box<dyn DynBatch>,
    methods: BatchMethods,
    origin: Arc<Origin>,
    scope: Scope,
    needs_abort: AtomicBool,
}

/// What the objects of one client definition share.
struct Origin {
    /// The name of the definition.
    name: Arc<str>,
    /// The runtime that registered the definition. It runs the factory and
    /// the abort of each object.
    runtime: Handle,
    /// Whether the subscription runs in mock mode. The abort of a group
    /// object then runs the merges of the client first, so a merge that
    /// breaks its contract shows in a test.
    mock: bool,
    /// The alert of a failed size read.
    size_failed: RetryAlert,
}

/// The size read of a client object. It calls the client's `size` when it
/// is first polled, so no client code runs under the slot mutex.
pub(crate) struct ClientSize(Arc<ClientObject>);

impl BatchMethods {
    /// The object has `abort`.
    pub const ABORT: Self = Self(1 << 4);
    /// The object has `flush`.
    pub const FLUSH: Self = Self(1);
    /// The object has `merge`.
    pub const MERGE: Self = Self(1 << 1);
    /// The object has `post_flush`.
    pub const POST_FLUSH: Self = Self(1 << 3);
    /// The object has `pre_flush`.
    pub const PRE_FLUSH: Self = Self(1 << 2);
    /// The object has `size`.
    pub const SIZE: Self = Self(1 << 5);

    /// Whether the set has every method of `methods`.
    #[must_use]
    pub const fn has(self, methods: Self) -> bool {
        self.0 & methods.0 == methods.0
    }

    /// Checks that an object with these methods can serve a definition.
    /// `grouped` says whether the definition has a `max_wait`, and `sized`
    /// whether it has a `max_size`.
    pub(crate) fn check(self, grouped: bool, sized: bool) -> Result<(), MissingMethod> {
        if !self.has(Self::FLUSH) {
            Err(MissingMethod::Flush)
        } else if grouped && !self.has(Self::MERGE) {
            Err(MissingMethod::Merge)
        } else if sized && !self.has(Self::SIZE) {
            Err(MissingMethod::Size)
        } else {
            Ok(())
        }
    }
}

impl BitOr for BatchMethods {
    type Output = Self;

    fn bitor(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }
}

impl ClientBatch {
    /// Wraps `object` of the definition `origin` in `scope`. A group object
    /// has room for the `capacity` members of a group.
    fn new(object: Box<dyn DynBatch>, origin: &Arc<Origin>, scope: Scope, capacity: usize) -> Self {
        let methods = object.methods();
        Self {
            held: Arc::new(ClientObject {
                object,
                methods,
                origin: Arc::clone(origin),
                scope,
                needs_abort: AtomicBool::new(true),
            }),
            merged: Vec::with_capacity(if scope == Scope::Group { capacity } else { 0 }),
            applied: 0,
        }
    }

    /// Whether the client object has `method`.
    fn has(&self, method: BatchMethods) -> bool {
        self.held.methods.has(method)
    }

    /// Merges the work of each member that the client object does not hold
    /// yet. A failed merge fails the group's step. When `cancel` fires during
    /// a merge, the step stops and fails, because the merge gets no signal.
    async fn merge_members(&mut self, cancel: CancelSignal<'_>) -> Result<(), ErasedBatchError> {
        while let Some(member) = self.merged.get(self.applied) {
            let merge = self.held.object.merge(&*member.object);
            select! {
                biased;
                merged = merge => merged?,
                () = cancel.on_cancel() => return Err(ErasedBatchError::Cancelled),
            }
            self.applied += 1;
        }
        Ok(())
    }

    /// The size reader of a definition with a `max_size`, whose objects all
    /// have `size`.
    pub(super) fn size(&self) -> SizeRead {
        SizeRead::Client(ClientSize(Arc::clone(&self.held)))
    }
}

impl ClientSize {
    /// Reads the size. A failed read gives the largest size, so the object
    /// counts as full. The first failed read of a definition logs at error,
    /// and each later one at warn.
    pub(crate) async fn read(self) -> usize {
        let ClientSize(held) = self;
        held.object.size().await.unwrap_or_else(|error| {
            let origin = &held.origin;
            log_at!(
                origin.size_failed.once(),
                batch = &*origin.name,
                %error,
                "The size method of a batch object of a language client failed, so Prosody \
                 treats the object as full. The object flushes alone and ends its run. Find \
                 why the size method failed."
            );
            usize::MAX
        })
    }
}

impl ClientObject {
    /// Marks the object as holding work that no successful flush covers.
    fn mark_unflushed(&self) {
        self.needs_abort.store(true, Ordering::Relaxed);
    }

    fn mark_flushed(&self) {
        self.needs_abort.store(false, Ordering::Relaxed);
    }
}

impl Batch for ClientBatch {
    type Error = ErasedBatchError;

    async fn flush(&mut self, cancel: CancelSignal<'_>) -> Result<(), ErasedBatchError> {
        self.merge_members(cancel).await?;
        self.held.object.flush(cancel).await?;
        self.held.mark_flushed();
        self.merged.iter().for_each(|held| held.mark_flushed());
        Ok(())
    }

    fn pre_flush(
        &mut self,
        cancel: CancelSignal<'_>,
    ) -> Option<impl Future<Output = Result<(), ErasedBatchError>> + Send> {
        self.has(BatchMethods::PRE_FLUSH).then(|| {
            self.held.mark_unflushed();
            async move {
                self.merge_members(cancel).await?;
                self.held.object.pre_flush(cancel).await
            }
        })
    }

    fn post_flush(self) -> impl Future<Output = Result<(), ErasedBatchError>> + Send {
        let step = self
            .has(BatchMethods::POST_FLUSH)
            .then(|| self.held.object.post_flush());
        OptionFuture::from(step).map(|result| result.unwrap_or(Ok(())))
    }

    fn abort(mut self) -> impl Future<Output = Result<(), ErasedBatchError>> + Send {
        let check = self.held.origin.mock && self.held.scope == Scope::Group;
        let task = if check || self.has(BatchMethods::ABORT) {
            let runtime = self.held.origin.runtime.clone();
            Some(runtime.spawn(async move {
                if check {
                    let canceller = Canceller::default();
                    self.merge_members(canceller.signal()).await?;
                }
                self.held.mark_flushed();
                let abort = self
                    .has(BatchMethods::ABORT)
                    .then(|| self.held.object.abort());
                OptionFuture::from(abort).await.unwrap_or(Ok(()))
            }))
        } else {
            self.held.mark_flushed();
            None
        };
        OptionFuture::from(task).map(|joined| {
            joined
                .unwrap_or(Ok(Ok(())))
                .unwrap_or_else(|error| Err(ErasedBatchError::stopped(error)))
        })
    }
}

impl Merge for ClientBatch {
    /// Adds `other` to the members of this group object. The group's first
    /// step merges it through the client. A group forms only for a
    /// definition with a `max_wait`, and every object of such a definition
    /// has `merge`.
    fn merge(&mut self, other: &Self) {
        self.merged.push(Arc::clone(&other.held));
    }
}

impl Drop for ClientObject {
    fn drop(&mut self) {
        if self.methods.has(BatchMethods::ABORT) && *self.needs_abort.get_mut() {
            let (abort, scope) = (self.object.abort(), self.scope);
            let name = Arc::clone(&self.origin.name);
            self.origin.runtime.spawn(async move {
                end_object::<ClientBatch, _>(&name, "abort", scope, abort).await;
            });
        }
    }
}

/// The error of a client batch: a failed method of a client object, an
/// object that lacks a method, or a refused access. A binding reads its
/// [`category`](Self::category) and [`message`](Self::message), as for
/// [`ErasedStateError`](crate::consumer::event_context::ErasedStateError).
#[derive(Debug, Error)]
pub enum ErasedBatchError {
    /// A method of the client object failed. `source` is the error that the
    /// binding gave, so the binding can raise it again.
    #[error("a batch method of a language client failed: {source}")]
    Method {
        /// The category that the client gave.
        category: ErasedCategory,
        /// The client's error.
        source: Box<dyn Error + Send + Sync>,
    },

    /// The object lacks a method that its definition needs. It is
    /// `Transient`, so the event retries and a fixed deploy can process it.
    #[error(transparent)]
    MissingMethod(MissingMethod),

    /// Prosody refused the access. It is `Transient`.
    #[error(transparent)]
    Access(#[from] BatchAccessError),

    /// The cancel signal of a group step fired while a merge of the client
    /// ran. The step stops, and the group fails. It is `Transient`.
    #[error("the cancel signal fired during a merge of a language client")]
    Cancelled,
}

impl ErasedBatchError {
    /// The error's category. A client batch error is never `Terminal`.
    #[must_use]
    pub fn category(&self) -> ErasedCategory {
        match self {
            Self::Method { category, .. } => *category,
            Self::MissingMethod(_) | Self::Access(_) | Self::Cancelled => ErasedCategory::Transient,
        }
    }

    /// The rendered error message.
    #[must_use]
    pub fn message(&self) -> String {
        self.to_string()
    }

    /// The `Transient` error of a client step whose task stopped before its
    /// end, as at shutdown.
    fn stopped(error: JoinError) -> Self {
        Self::Method {
            category: ErasedCategory::Transient,
            source: Box::new(error),
        }
    }
}

impl ClassifyError for ErasedBatchError {
    fn classify_error(&self) -> ErrorCategory {
        self.category().into()
    }
}
