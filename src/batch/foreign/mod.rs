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

use super::error::BatchConfigurationError;
use super::step::{Scope, release};
use super::{Batch, Merge, Signal};
use crate::consumer::event_context::ErasedCategory;
use crate::error::{ClassifyError, ErrorCategory};
use futures::future::BoxFuture;
use std::any::Any;
use std::error::Error;
use std::iter::once;
use std::ops::BitOr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use thiserror::Error;
use tokio::runtime::Handle;
use tokio::spawn;
use tracing::warn;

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

    /// The last answer of the object's own `should_flush`, which the binding
    /// keeps. Return `false` when the object has no such method. Run no
    /// client code here, because a lane calls it while it holds a lock.
    fn should_flush(&self) -> bool;

    /// Adds the work of `other`, an object of the same definition. Upcast
    /// `other` to `&dyn Any` to downcast it. A lane calls it on a Tokio
    /// worker while it holds the lane lock, and each user of the lane waits
    /// for it. So keep it short.
    ///
    /// # Errors
    ///
    /// A failed merge fails the group, and each member then runs alone.
    fn merge(&self, other: &dyn Foreign) -> Result<(), ForeignError>;

    /// Runs after the source commits.
    fn post_flush(&self) -> BoxFuture<'static, Result<(), ForeignError>>;

    /// Releases the work of a failed attempt. The future keeps its own
    /// reference to the object. Prosody runs it on its own task, so the
    /// call runs to its end.
    fn abort(&self) -> BoxFuture<'static, Result<(), ForeignError>>;
}

/// The factory of a client batch definition.
pub trait ForeignFactory: Send + Sync + 'static {
    /// Makes one object: the group object of a lane, or the object of an
    /// async access.
    fn make(&self) -> BoxFuture<'static, Result<Box<dyn Foreign>, ForeignError>>;
}

/// The set of methods that a client object has. Join methods with `|`.
///
/// An object serves a definition only when it has `flush`, and also `merge`
/// when the definition has a linger. Without `pre_flush`, the object flushes
/// in phase 1. Without `abort` or `post_flush`, that end does nothing.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Methods(u8);

/// A client batch object, as a Rust batch.
pub struct ForeignBatch {
    held: Arc<Held>,
    /// The members that merged into this group object. A group holds each
    /// member until the group ends, because the group can still land the
    /// member's work.
    merged: Vec<Arc<Held>>,
    /// The error of a failed merge. The group's first step fails with it.
    broken: Option<ForeignError>,
}

/// One client object, and whether its drop owes an abort.
///
/// The abort of an object runs at most once, and never after a flush that
/// covers the object's work returned `Ok`. An object owes its abort while it
/// can hold work that no such flush covers: from its make, and again from
/// each access and each prepare. A landed flush and an explicit abort settle
/// it. When the last holder drops an object that owes its abort, the abort
/// runs on a detached task, best-effort.
struct Held {
    object: Box<dyn Foreign>,
    methods: Methods,
    scope: Scope,
    owes: AtomicBool,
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

    /// Whether the set has every method of `methods`.
    #[must_use]
    pub const fn has(self, methods: Self) -> bool {
        self.0 & methods.0 == methods.0
    }

    /// Checks that an object with these methods can serve a definition that
    /// `lingers` or not.
    pub(crate) fn check(self, lingers: bool) -> Result<(), BatchConfigurationError> {
        let missing = if !self.has(Self::FLUSH) {
            "flush"
        } else if lingers && !self.has(Self::MERGE) {
            "merge"
        } else {
            return Ok(());
        };
        Err(BatchConfigurationError::Methods { missing })
    }
}

impl BitOr for Methods {
    type Output = Self;

    fn bitor(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }
}

impl ForeignBatch {
    /// Wraps `object` in `scope`. A group object has room for `members`.
    fn new(object: Box<dyn Foreign>, scope: Scope, members: usize) -> Self {
        let methods = object.methods();
        Self {
            held: Arc::new(Held {
                object,
                methods,
                scope,
                owes: AtomicBool::new(true),
            }),
            merged: Vec::with_capacity(members),
            broken: None,
        }
    }

    /// The client object. A binding downcasts it to its own type to give the
    /// object to the handler.
    #[must_use]
    pub fn object(&self) -> &dyn Foreign {
        &*self.held.object
    }

    /// Whether the client object has `method`.
    fn has(&self, method: Methods) -> bool {
        self.held.methods.has(method)
    }

    /// Marks the object as holding work that no landed flush covers.
    fn owe(&self) {
        self.held.owes.store(true, Ordering::Relaxed);
    }
}

impl Held {
    fn settle(&self) {
        self.owes.store(false, Ordering::Relaxed);
    }
}

impl Batch for ForeignBatch {
    type Error = ForeignError;

    async fn flush(&mut self, signal: Signal<'_>) -> Result<(), ForeignError> {
        self.held.object.flush(signal).await?;
        for held in once(&self.held).chain(&self.merged) {
            held.settle();
        }
        Ok(())
    }

    fn should_flush(&self) -> bool {
        self.broken.is_some() || self.held.object.should_flush()
    }

    fn pre_flush(
        &mut self,
        signal: Signal<'_>,
    ) -> Option<impl Future<Output = Result<(), ForeignError>> + Send> {
        let broken = self.broken.take();
        (broken.is_some() || self.has(Methods::PRE_FLUSH)).then(|| {
            self.owe();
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
        async move {
            match step {
                Some(step) => step.await,
                None => Ok(()),
            }
        }
    }

    fn abort(self) -> impl Future<Output = Result<(), ForeignError>> + Send {
        self.held.settle();
        let task = self
            .has(Methods::ABORT)
            .then(|| spawn(self.held.object.abort()));
        async move {
            match task {
                Some(task) => task.await.unwrap_or_else(|error| {
                    Err(ForeignError::Method {
                        category: ErasedCategory::Transient,
                        source: Box::new(error),
                    })
                }),
                None => Ok(()),
            }
        }
    }
}

impl Merge for ForeignBatch {
    /// Merges `other` through the client. A lane forms only for a definition
    /// with a linger, and every object of such a definition has `merge`.
    fn merge(&mut self, other: &Self) {
        if self.broken.is_some() {
            return;
        }
        match self.held.object.merge(&*other.held.object) {
            Ok(()) => self.merged.push(Arc::clone(&other.held)),
            Err(error) => self.broken = Some(error),
        }
    }
}

impl Drop for Held {
    fn drop(&mut self) {
        if !self.methods.has(Methods::ABORT) || !*self.owes.get_mut() {
            return;
        }
        if let Ok(runtime) = Handle::try_current() {
            let abort = self.object.abort();
            runtime.spawn(release::<ForeignBatch, _>("abort", self.scope, abort));
        } else {
            warn!(
                "A batch object of a language client dropped outside the Tokio runtime, so \
                 Prosody cannot run its abort. Do not keep a batch guard after the handler \
                 returns."
            );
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
    Shape(BatchConfigurationError),
}

impl ClassifyError for ForeignError {
    fn classify_error(&self) -> ErrorCategory {
        match self {
            Self::Method { category, .. } => (*category).into(),
            Self::Shape(_) => ErrorCategory::Transient,
        }
    }
}
