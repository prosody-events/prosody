//! The batch objects of the language clients.
//!
//! A language client puts each of its batch objects behind [`ErasedBatch`].
//! Prosody wraps each object in one batch type, [`ClientBatch`], so a client
//! object gets the same phases, mergers, and runs as a Rust batch object. This
//! module and the erased context are the only places where batches use
//! runtime dispatch.

mod definition;

#[cfg(test)]
pub(crate) use definition::ErasedSet;
pub use definition::{ErasedDefinition, ErasedHandle};
pub(crate) use definition::{handles, set};

use super::error::MissingMethod;
use super::method::{Scope, end_object};
use super::{Batch, BatchGuard, Merge, Signal};
use crate::consumer::event_context::ErasedCategory;
use crate::error::{ClassifyError, ErrorCategory};
use futures::FutureExt;
use futures::future::{BoxFuture, OptionFuture};
use std::any::Any;
use std::error::Error;
use std::ops::{BitOr, Deref};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use thiserror::Error;
use tokio::runtime::Handle;

/// One batch object of a language client. The object stays in its own
/// runtime, and Rust holds only a reference to it.
///
/// Prosody calls a method only when [`ErasedBatch::methods`] says that the
/// object has it. Each method returns the client's error with its category.
pub trait ErasedBatch: Any + Send + Sync {
    /// The methods that the object has. Prosody reads them once, when the
    /// factory returns the object.
    fn methods(&self) -> BatchMethods;

    /// Applies the work durably.
    fn flush<'a>(&'a self, signal: Signal<'a>) -> BoxFuture<'a, Result<(), ErasedBatchError>>;

    /// Prepares the work for phase 2. An error rejects the prepare.
    fn pre_flush<'a>(&'a self, signal: Signal<'a>) -> BoxFuture<'a, Result<(), ErasedBatchError>>;

    /// The object's own size. The binding reads it on the client's thread
    /// before each handler call returns, and stores the value. `None` when the
    /// object has no `size` method, so Prosody counts messages. Run no client
    /// code here.
    fn size(&self) -> Option<usize>;

    /// Adds the work of `other`, an object of the same definition. Upcast
    /// `other` to `&dyn Any` to downcast it. The merge task waits for the
    /// merge on a Tokio worker, so keep it short.
    ///
    /// # Errors
    ///
    /// A failed merge fails the group, and each member then runs alone.
    fn merge(&self, other: &dyn ErasedBatch) -> Result<(), ErasedBatchError>;

    /// Runs after the source commits.
    fn post_flush(&self) -> BoxFuture<'static, Result<(), ErasedBatchError>>;

    /// Releases the work that no successful flush covers. The future keeps its
    /// own reference to the object. Prosody runs it on its own task, so the
    /// call runs to its end.
    ///
    /// Prosody calls it at most once for each object, and never after a
    /// flush that covers the object's work returned `Ok`. A failed attempt
    /// calls it.
    ///
    /// A new object, each access, and each prepare mark the object as holding
    /// work that no such flush covers. A successful flush and an abort clear
    /// the mark. When the last holder drops a marked object, Prosody calls its
    /// abort on a detached task, best-effort.
    ///
    /// The client can keep a reference and add work after a `commit()`. That
    /// work gets an abort only when an access follows the `commit()`.
    fn abort(&self) -> BoxFuture<'static, Result<(), ErasedBatchError>>;
}

/// The factory of a client batch definition.
pub trait ErasedFactory: Send + Sync + 'static {
    /// Makes one object: the group object of a merger, or the object of an
    /// async access. Prosody can drop this future before it returns. The
    /// binding then ends the object that the client factory still returns.
    fn make(&self) -> BoxFuture<'static, Result<Box<dyn ErasedBatch>, ErasedBatchError>>;
}

/// The set of methods that a client object has. Join methods with `|`.
///
/// An object serves a definition only when it has `flush`, and also `merge`
/// when the definition has a linger. Without `pre_flush`, the object flushes
/// in phase 1. Without `abort` or `post_flush`, that step does nothing.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct BatchMethods(u8);

/// Access to the client object of one attempt. It dereferences to the
/// object, which a binding downcasts to its own type. Drop it immediately.
/// Never keep it across an await. While it lives, a sync access of the same
/// definition fails `Busy`, and an async access waits for its drop. A guard
/// that is alive when the handler returns fails the attempt.
#[derive(Debug)]
pub struct ErasedGuard<'a>(BatchGuard<'a, ClientBatch>);

/// A client batch object, as a Rust batch. It calls the client's `abort` by
/// the rule of [`ErasedBatch::abort`]. Only the merger merges it. It stays
/// `pub`, because the sealed definition traits name it in an associated type.
pub struct ClientBatch {
    held: Arc<ClientObject>,
    /// The members that merged into this group object. A group holds each
    /// member until the group ends, because the group flush can still cover
    /// the member's work.
    merged: Vec<Arc<ClientObject>>,
    /// The error of a failed merge. The group's first step fails with it.
    merge_error: Option<ErasedBatchError>,
}

/// One client object, and whether its drop must run an abort, by the rule of
/// [`ErasedBatch::abort`]. The drop spawns the abort on `runtime`, so it also
/// runs when the object drops on a thread of the client.
struct ClientObject {
    object: Box<dyn ErasedBatch>,
    methods: BatchMethods,
    scope: Scope,
    needs_abort: AtomicBool,
    runtime: Handle,
}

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

    /// Whether the set has every method of `methods`.
    #[must_use]
    pub const fn has(self, methods: Self) -> bool {
        self.0 & methods.0 == methods.0
    }

    /// Checks that an object with these methods can serve a definition.
    /// `lingers` says whether the definition has a linger.
    pub(crate) fn check(self, lingers: bool) -> Result<(), MissingMethod> {
        if !self.has(Self::FLUSH) {
            Err(MissingMethod::Flush)
        } else if lingers && !self.has(Self::MERGE) {
            Err(MissingMethod::Merge)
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
    /// Wraps `object` in `scope`, with its aborts on `runtime`. A group
    /// object has room for the `places` members of its merger.
    fn new(object: Box<dyn ErasedBatch>, scope: Scope, places: usize, runtime: Handle) -> Self {
        let methods = object.methods();
        Self {
            held: Arc::new(ClientObject {
                object,
                methods,
                scope,
                needs_abort: AtomicBool::new(true),
                runtime,
            }),
            merged: Vec::with_capacity(if scope == Scope::Group { places } else { 0 }),
            merge_error: None,
        }
    }

    /// Whether the client object has `method`.
    fn has(&self, method: BatchMethods) -> bool {
        self.held.methods.has(method)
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

    async fn flush(&mut self, signal: Signal<'_>) -> Result<(), ErasedBatchError> {
        self.held.object.flush(signal).await?;
        self.held.mark_flushed();
        self.merged.iter().for_each(|held| held.mark_flushed());
        Ok(())
    }

    fn size(&self) -> Option<usize> {
        self.held.object.size()
    }

    fn pre_flush(
        &mut self,
        signal: Signal<'_>,
    ) -> Option<impl Future<Output = Result<(), ErasedBatchError>> + Send> {
        let merge_error = self.merge_error.take();
        (merge_error.is_some() || self.has(BatchMethods::PRE_FLUSH)).then(|| {
            self.held.mark_unflushed();
            let object = &self.held.object;
            async move {
                match merge_error {
                    Some(error) => Err(error),
                    None => object.pre_flush(signal).await,
                }
            }
        })
    }

    fn post_flush(self) -> impl Future<Output = Result<(), ErasedBatchError>> + Send {
        let step = self
            .has(BatchMethods::POST_FLUSH)
            .then(|| self.held.object.post_flush());
        OptionFuture::from(step).map(|result| result.unwrap_or(Ok(())))
    }

    fn abort(self) -> impl Future<Output = Result<(), ErasedBatchError>> + Send {
        self.held.mark_flushed();
        let task = self
            .has(BatchMethods::ABORT)
            .then(|| self.held.runtime.spawn(self.held.object.abort()));
        OptionFuture::from(task).map(|joined| {
            joined.unwrap_or(Ok(Ok(()))).unwrap_or_else(|error| {
                Err(ErasedBatchError::Method {
                    category: ErasedCategory::Transient,
                    source: Box::new(error),
                })
            })
        })
    }
}

impl Merge for ClientBatch {
    /// Merges `other` through the client. A merger forms only for a definition
    /// with a linger, and every object of such a definition has `merge`.
    fn merge(&mut self, other: &Self) {
        if self.merge_error.is_none() {
            match self.held.object.merge(&*other.held.object) {
                Ok(()) => self.merged.push(Arc::clone(&other.held)),
                Err(error) => self.merge_error = Some(error),
            }
        }
    }
}

impl Deref for ErasedGuard<'_> {
    type Target = dyn ErasedBatch;

    fn deref(&self) -> &dyn ErasedBatch {
        &*self.0.held.object
    }
}

impl Drop for ClientObject {
    fn drop(&mut self) {
        if self.methods.has(BatchMethods::ABORT) && *self.needs_abort.get_mut() {
            let abort = self.object.abort();
            self.runtime
                .spawn(end_object::<ClientBatch, _>("abort", self.scope, abort));
        }
    }
}

/// A failed method of a client batch object, or an object that lacks a
/// method.
#[derive(Debug, Error)]
pub enum ErasedBatchError {
    /// A method of the client object failed.
    #[error("a batch method of a language client failed: {source}")]
    Method {
        /// The category that the client gave. A client error is never
        /// `Terminal`.
        category: ErasedCategory,
        /// The client's error.
        source: Box<dyn Error + Send + Sync>,
    },

    /// The object lacks a method that its definition needs. It classifies
    /// `Transient`, so the event retries and a fixed deploy can process it.
    #[error(transparent)]
    Shape(MissingMethod),
}

impl ClassifyError for ErasedBatchError {
    fn classify_error(&self) -> ErrorCategory {
        match self {
            Self::Method { category, .. } => (*category).into(),
            Self::Shape(_) => ErrorCategory::Transient,
        }
    }
}
