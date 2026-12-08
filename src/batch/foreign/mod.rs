//! The batch objects of the language clients.
//!
//! A language client puts each of its batch objects behind [`Foreign`].
//! Prosody wraps each object in one batch type, [`ForeignBatch`], so a client
//! object gets the same phases, lanes, and runs as a Rust batch object. This
//! module and the erased context are the only places where batches use
//! runtime dispatch.

mod definition;

#[cfg(test)]
pub(crate) use definition::ForeignSet;
pub use definition::{ForeignDefinition, ForeignHandle};
pub(crate) use definition::{handles, set};

use super::error::MissingMethod;
use super::step::{Scope, release};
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
/// Prosody calls a method only when [`Foreign::methods`] says that the object
/// has it. Each method returns the client's error with its category.
pub trait Foreign: Any + Send + Sync {
    /// The methods that the object has. Prosody reads them once, when the
    /// factory returns the object.
    fn methods(&self) -> Methods;

    /// Applies the work durably.
    fn flush<'a>(&'a self, signal: Signal<'a>) -> BoxFuture<'a, Result<(), ForeignError>>;

    /// Prepares the work, or votes. An error votes no.
    fn pre_flush<'a>(&'a self, signal: Signal<'a>) -> BoxFuture<'a, Result<(), ForeignError>>;

    /// The last answer of the object's own `size`, which the binding keeps
    /// and renews when each handler call returns. Prosody reads it only when
    /// the object has `size`, and only for a definition with a limit. Run no
    /// client code here.
    fn size(&self) -> usize;

    /// Adds the work of `other`, an object of the same definition. Upcast
    /// `other` to `&dyn Any` to downcast it. The lane task waits for the
    /// merge on a Tokio worker, so keep it short.
    ///
    /// # Errors
    ///
    /// A failed merge fails the group, and each member then runs alone.
    fn merge(&self, other: &dyn Foreign) -> Result<(), ForeignError>;

    /// Runs after the source commits.
    fn post_flush(&self) -> BoxFuture<'static, Result<(), ForeignError>>;

    /// Releases the work that no landed flush covers. The future keeps its
    /// own reference to the object. Prosody runs it on its own task, so the
    /// call runs to its end.
    ///
    /// Prosody calls it at most once for each object, and never after a
    /// flush that covers the object's work returned `Ok`. A failed attempt
    /// calls it. The make, each access, and each prepare mark the object as
    /// holding work that no such flush covers. A landed flush and an abort
    /// clear the mark. When the last holder drops a marked object, Prosody
    /// calls its abort on a detached task, best-effort. Work that the client
    /// adds through a kept reference after a mid-handler commit gets that
    /// abort only when an access follows the commit.
    fn abort(&self) -> BoxFuture<'static, Result<(), ForeignError>>;
}

/// The factory of a client batch definition.
pub trait ForeignFactory: Send + Sync + 'static {
    /// Makes one object: the group object of a lane, or the object of an
    /// async access. Prosody can drop this future before it returns. The
    /// binding then ends the object that the client factory still returns.
    fn make(&self) -> BoxFuture<'static, Result<Box<dyn Foreign>, ForeignError>>;
}

/// The set of methods that a client object has. Join methods with `|`.
///
/// An object serves a definition only when it has `flush`, and also `merge`
/// when the definition has a linger. Without `pre_flush`, the object flushes
/// in phase 1. Without `abort` or `post_flush`, that end does nothing.
/// Without `size`, the object counts messages.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Methods(u8);

/// Access to the client object of one attempt. It dereferences to the
/// object, which a binding downcasts to its own type. Drop it at once, and
/// never keep it across an await. While it lives, a sync access of the same
/// definition fails `Busy`, and an async access waits for its drop. A guard
/// that is alive when the handler returns fails the attempt.
#[derive(Debug)]
pub struct ForeignGuard<'a>(BatchGuard<'a, ForeignBatch>);

/// A client batch object, as a Rust batch. It calls the client's `abort` by
/// the rule of [`Foreign::abort`]. Only the lane merges it. It stays `pub`,
/// because the sealed definition traits name it in an associated type.
pub struct ForeignBatch {
    held: Arc<Held>,
    /// The members that merged into this group object. A group holds each
    /// member until the group ends, because the group can still land the
    /// member's work.
    merged: Vec<Arc<Held>>,
    /// The error of a failed merge. The group's first step fails with it.
    broken: Option<ForeignError>,
}

/// One client object, and whether its drop owes an abort, by the rule of
/// [`Foreign::abort`]. The drop spawns the abort on `runtime`, so it also
/// runs when the object drops on a thread of the client.
struct Held {
    object: Box<dyn Foreign>,
    methods: Methods,
    scope: Scope,
    owes: AtomicBool,
    runtime: Handle,
}

impl Methods {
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

    /// Checks that an object with these methods can serve a definition that
    /// `lingers` or not.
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

impl BitOr for Methods {
    type Output = Self;

    fn bitor(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }
}

impl ForeignBatch {
    /// Wraps `object` in `scope`, with its aborts on `runtime`. A group
    /// object has room for the `places` members of its lane.
    fn new(object: Box<dyn Foreign>, scope: Scope, places: usize, runtime: Handle) -> Self {
        let methods = object.methods();
        Self {
            held: Arc::new(Held {
                object,
                methods,
                scope,
                owes: AtomicBool::new(true),
                runtime,
            }),
            merged: Vec::with_capacity(if scope == Scope::Group { places } else { 0 }),
            broken: None,
        }
    }

    /// Whether the client object has `method`.
    fn has(&self, method: Methods) -> bool {
        self.held.methods.has(method)
    }
}

impl Held {
    /// Marks the object as holding work that no landed flush covers.
    fn owe(&self) {
        self.owes.store(true, Ordering::Relaxed);
    }

    fn settle(&self) {
        self.owes.store(false, Ordering::Relaxed);
    }
}

impl Batch for ForeignBatch {
    type Error = ForeignError;

    async fn flush(&mut self, signal: Signal<'_>) -> Result<(), ForeignError> {
        self.held.object.flush(signal).await?;
        self.held.settle();
        self.merged.iter().for_each(|held| held.settle());
        Ok(())
    }

    fn size(&self) -> Option<usize> {
        self.has(Methods::SIZE).then(|| self.held.object.size())
    }

    fn pre_flush(
        &mut self,
        signal: Signal<'_>,
    ) -> Option<impl Future<Output = Result<(), ForeignError>> + Send> {
        let broken = self.broken.take();
        (broken.is_some() || self.has(Methods::PRE_FLUSH)).then(|| {
            self.held.owe();
            let object = &self.held.object;
            async move {
                match broken {
                    Some(error) => Err(error),
                    None => object.pre_flush(signal).await,
                }
            }
        })
    }

    fn post_flush(self) -> impl Future<Output = Result<(), ForeignError>> + Send {
        let step = self
            .has(Methods::POST_FLUSH)
            .then(|| self.held.object.post_flush());
        OptionFuture::from(step).map(|result| result.unwrap_or(Ok(())))
    }

    fn abort(self) -> impl Future<Output = Result<(), ForeignError>> + Send {
        self.held.settle();
        let task = self
            .has(Methods::ABORT)
            .then(|| self.held.runtime.spawn(self.held.object.abort()));
        OptionFuture::from(task).map(|joined| {
            joined.unwrap_or(Ok(Ok(()))).unwrap_or_else(|error| {
                Err(ForeignError::Method {
                    category: ErasedCategory::Transient,
                    source: Box::new(error),
                })
            })
        })
    }
}

impl Merge for ForeignBatch {
    /// Merges `other` through the client. A lane forms only for a definition
    /// with a linger, and every object of such a definition has `merge`.
    fn merge(&mut self, other: &Self) {
        if self.broken.is_none() {
            match self.held.object.merge(&*other.held.object) {
                Ok(()) => self.merged.push(Arc::clone(&other.held)),
                Err(error) => self.broken = Some(error),
            }
        }
    }
}

impl Deref for ForeignGuard<'_> {
    type Target = dyn Foreign;

    fn deref(&self) -> &dyn Foreign {
        &*self.0.held.object
    }
}

impl Drop for Held {
    fn drop(&mut self) {
        if self.methods.has(Methods::ABORT) && *self.owes.get_mut() {
            let abort = self.object.abort();
            self.runtime
                .spawn(release::<ForeignBatch, _>("abort", self.scope, abort));
        }
    }
}

/// A failed method of a client batch object, or an object that lacks a
/// method.
#[derive(Debug, Error)]
pub enum ForeignError {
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

impl ClassifyError for ForeignError {
    fn classify_error(&self) -> ErrorCategory {
        match self {
            Self::Method { category, .. } => (*category).into(),
            Self::Shape(_) => ErrorCategory::Transient,
        }
    }
}
