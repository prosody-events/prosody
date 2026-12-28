//! The errors of a batch definition, of batch access, of a mid-handler
//! commit, and of the end of an attempt.

use super::CallLimitError;
use super::set::{MAX_DEFINITIONS, MAX_GROUP_CAPACITY};
use crate::error::{ClassifyError, ErrorCategory, Release};
use humantime::format_duration;
use std::error::Error;
use std::fmt::{self, Debug, Display, Formatter};
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;

/// A batch definition that Prosody refused.
#[derive(Clone, Debug, Eq, Error, PartialEq)]
pub enum BatchConfigurationError {
    /// The `max_wait` is above the flush budget.
    #[error(
        "the max_wait {} of a batch is above its flush budget {}. The flush budget is a quarter of \
         the smaller of two values: PROSODY_TIMEOUT, and PROSODY_STALL_THRESHOLD less \
         PROSODY_TIMEOUT. Use a shorter max_wait, or increase those two settings.",
        format_duration(*max_wait),
        format_duration(*budget)
    )]
    MaxWaitTooLong {
        /// The `max_wait` of the definition.
        max_wait: Duration,
        /// The flush budget.
        budget: Duration,
    },

    /// A definition has a `max_wait`, and the group capacity of its
    /// subscription is below two.
    #[error(
        "a batch has a max_wait, and the group capacity of its subscription is {capacity}. A \
         group flush needs a capacity of at least 2. The group capacity is the smallest of \
         {MAX_GROUP_CAPACITY}, half of PROSODY_MAX_CONCURRENCY, and half of \
         PROSODY_MAX_UNCOMMITTED. Set PROSODY_MAX_CONCURRENCY and PROSODY_MAX_UNCOMMITTED to at \
         least 4, or remove the max_wait."
    )]
    GroupCapacityTooSmall {
        /// The group capacity of the subscription.
        capacity: usize,
    },

    /// A batch class or object of a language client lacks a method that its
    /// definition needs.
    #[error(transparent)]
    MissingMethod(#[from] MissingMethod),

    /// A language client gave a batch limit of zero.
    #[error("a limit of a batch is 0. Give a limit of at least 1, or remove the limit.")]
    ZeroLimit,

    /// A language client gave an option that no batch has.
    #[error(
        "Prosody does not know the batch option {key}. The batch options are max_wait, max_size, \
         and max_messages."
    )]
    UnknownOption {
        /// The option key.
        key: String,
    },

    /// A language client gave more definitions than one subscription can hold.
    #[error("a subscription has {count} batch definitions. Give it at most {MAX_DEFINITIONS}.")]
    TooManyDefinitions {
        /// The number of definitions.
        count: usize,
    },
}

/// A method that a batch class or object of a language client lacks.
#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
pub enum MissingMethod {
    /// The class or object has no `flush`.
    #[error("a batch of a language client has no flush method. Add a flush method.")]
    Flush,

    /// The definition has a `max_wait`, and the class or object has no
    /// `merge`.
    #[error(
        "a batch of a language client has a max_wait and no merge method. Add a merge method, or \
         remove the max_wait."
    )]
    Merge,

    /// The definition has a `max_size`, and the class or object has no
    /// `size`.
    #[error(
        "a batch of a language client has a max_size and no size method. Add a size method, or \
         remove the max_size."
    )]
    Size,
}

/// A batch access that Prosody refused. Every variant is `Transient`, so a
/// setup mistake cannot drop a message.
#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
pub enum BatchAccessError {
    /// The handler call that owns the context has already returned.
    #[error(
        "the handler call of this context has already returned. Await all work that uses a batch \
         before the handler returns."
    )]
    Terminated,

    /// The subscription did not register the handle, or the context has no
    /// batch support or no producer, as in direct mode and the low-level
    /// consumers.
    #[error(
        "the subscription of this context did not register the batch, or this context cannot \
         send. Use the handle that subscribe_with gave to this subscription. Send only from a \
         high-level client handler."
    )]
    Unregistered,

    /// The access runs inside an access closure of the same batch. It fails
    /// immediately, because the task would wait for itself.
    #[error(
        "a batch access ran inside an access of the same batch. End each access before the next \
         access of the same batch."
    )]
    Reentered,

    /// The sends of the handler call exceed the limit of one call of an
    /// input that sends transactionally. The call holds no more records, and
    /// its attempt fails even when the handler ignores the error. The event
    /// retries until an operator raises the limit.
    #[error(transparent)]
    CallLimit(#[from] CallLimitError),
}

/// A failed [`send`](crate::consumer::event_context::EventContext::send).
#[derive(Debug, Error)]
pub enum SendError<E> {
    /// Prosody refused the send.
    #[error(transparent)]
    Access(#[from] BatchAccessError),

    /// The payload did not serialize. It is `Permanent`.
    #[error("the payload of the send did not serialize: {0}")]
    Serialization(E),
}

/// A failed [`batch_async`](crate::consumer::event_context::EventContext::batch_async)
/// access.
#[derive(Debug, Error)]
pub enum BatchAsyncError<E> {
    /// Prosody refused the access.
    #[error(transparent)]
    Access(#[from] BatchAccessError),

    /// The factory failed to make the object. It keeps the factory error's
    /// category.
    #[error(transparent)]
    Make(E),
}

/// A `commit()` that could not flush the attempt's batch work first. It wrote
/// no keyed state. Prosody can already have written some held work. A failed
/// flush also fails the attempt. A refused commit fails the attempt only when
/// the handler returns the error.
#[derive(Clone, Debug, Eq, Error, PartialEq)]
pub enum FlushError {
    /// The commit runs inside an access closure. It fails immediately,
    /// because it would wait for that closure. This is the commit's form of
    /// [`BatchAccessError::Reentered`].
    #[error("a commit ran inside a batch access. End the access before the commit.")]
    Reentered,

    /// A phase of the batch failed. It keeps the failure's category.
    #[error("batch {batch} failed to flush before the commit: {cause}")]
    Batch {
        /// The name of the batch.
        batch: Arc<str>,

        /// The category of the failure.
        category: ErrorCategory,

        /// Why the batch did not flush.
        cause: FlushCause,
    },
}

/// Why held work did not flush.
#[derive(Clone, Debug, Eq, Error, PartialEq)]
pub enum FlushCause {
    /// The consumer gave up the partition, and nothing failed.
    #[error("{0}")]
    Released(Release),

    /// A commit did not publish the held sends. An earlier log has the reason.
    #[error("a commit of the handler did not publish the held sends")]
    Unpublished,

    /// The text of the error that failed the flush. Its type depends on the
    /// context and the outbox of the call.
    #[error("{0}")]
    Failed(Arc<str>),
}

/// The batch method of a failed step.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Method {
    /// The pre-flush in phase 1.
    PreFlush,
    /// The flush in phase 1 or phase 2.
    Flush,
}

/// Why the end of a successful handler call failed.
#[derive(Debug, Error)]
pub enum PhaseFailure<F> {
    /// A batch method failed.
    #[error(transparent)]
    Batch(BatchFailure<F>),

    /// The store rejected the stage of keyed state, and the attempt has an
    /// object with a pre-flush or is a run of two or more calls. Keyed state
    /// cannot commit, so no object with a pre-flush flushes, and a run splits.
    #[error("the store rejected the keyed-state changes of the attempt")]
    StageRejected,

    /// Shutdown stopped the stage of keyed state.
    #[error("shutdown stopped the stage of the keyed state")]
    StageAbandoned,

    /// A flush of the held sends or the held timers failed. It keeps the
    /// failure's category.
    #[error("the held work of {batch} failed to flush: {cause}")]
    HeldWork {
        /// The name of Prosody's batch.
        batch: &'static str,

        /// The category of the failure.
        category: ErrorCategory,
        /// Why the work did not flush.
        cause: FlushCause,
    },
}

/// A failed batch method.
#[derive(Debug, Error)]
#[error("{method} of batch {batch} failed: {cause}")]
pub struct BatchFailure<F> {
    /// The name of the batch: the batch type, or the name of a language
    /// client's definition.
    pub batch: Arc<str>,

    /// The method that failed.
    pub method: Method,

    /// The error's category. See [`CancelSignal`](super::CancelSignal) for an error
    /// after the cancel signal fired.
    pub category: ErrorCategory,

    /// The batch error.
    #[source]
    pub cause: F,
}

/// The error of the leaf: the handler's error, or a failure at the end of a
/// successful call. The second variant keeps the call's output for the
/// `after_abort` hook.
pub enum AttemptError<E, O, F> {
    /// The handler failed. The end of the attempt staged and flushed
    /// nothing.
    Handler(E),

    /// The handler failed after a release of the partition failed a commit of
    /// the call. `error` need not carry the release.
    Released {
        /// The handler's error.
        error: E,
        /// Why the consumer gave up the partition.
        release: Release,
    },

    /// The handler succeeded, and the end of the attempt failed.
    Phase {
        /// The handler's output.
        output: O,

        /// The most severe failure of the phases.
        failure: PhaseFailure<F>,
    },
}

/// The error of one batch in a list of definitions: the head's, or one of the
/// tail's.
#[derive(Debug, Error)]
pub enum Cause<H, T> {
    /// The error of the first definition.
    #[error(transparent)]
    Head(H),
    /// The error of a later definition.
    #[error(transparent)]
    Tail(T),
}

impl ClassifyError for BatchAccessError {
    fn classify_error(&self) -> ErrorCategory {
        ErrorCategory::Transient
    }
}

impl<E> ClassifyError for SendError<E> {
    fn classify_error(&self) -> ErrorCategory {
        match self {
            Self::Access(error) => error.classify_error(),
            Self::Serialization(_) => ErrorCategory::Permanent,
        }
    }
}

impl<E: ClassifyError> ClassifyError for BatchAsyncError<E> {
    fn classify_error(&self) -> ErrorCategory {
        match self {
            Self::Access(error) => error.classify_error(),
            Self::Make(error) => error.classify_error(),
        }
    }
}

impl ClassifyError for FlushError {
    fn classify_error(&self) -> ErrorCategory {
        match self {
            Self::Reentered => ErrorCategory::Transient,
            Self::Batch { category, .. } => *category,
        }
    }

    fn released(&self) -> Option<Release> {
        match self {
            Self::Reentered => None,
            Self::Batch { cause, .. } => cause.released(),
        }
    }
}

impl FlushCause {
    /// The cause that `error` gives.
    pub(crate) fn new<E: ClassifyError + Display>(error: &E) -> Self {
        (error.released()).map_or_else(|| Self::failed(error), Self::Released)
    }

    /// The failure `error`, as text.
    fn failed(error: &impl Display) -> Self {
        Self::Failed(format!("{error:#}").into())
    }

    /// The release that caused it, if any.
    fn released(&self) -> Option<Release> {
        let Self::Released(release) = self else {
            return None;
        };
        Some(*release)
    }
}

impl Method {
    /// The method's name, which logs and metric attributes carry.
    pub(crate) const fn name(self) -> &'static str {
        match self {
            Self::PreFlush => "pre_flush",
            Self::Flush => "flush",
        }
    }
}

impl Display for Method {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

impl<F> BatchFailure<F> {
    /// The failure with its cause in a wider error type.
    pub(crate) fn map<G, M: FnOnce(F) -> G>(self, cause: M) -> BatchFailure<G> {
        BatchFailure {
            batch: self.batch,
            method: self.method,
            category: self.category,
            cause: cause(self.cause),
        }
    }
}

impl<F> ClassifyError for PhaseFailure<F> {
    fn classify_error(&self) -> ErrorCategory {
        match self {
            Self::Batch(failure) => failure.category,
            Self::HeldWork { category, .. } => *category,
            Self::StageRejected => ErrorCategory::Permanent,
            Self::StageAbandoned => ErrorCategory::Terminal,
        }
    }

    fn released(&self) -> Option<Release> {
        match self {
            Self::HeldWork { cause, .. } => cause.released(),
            Self::Batch(_) | Self::StageRejected | Self::StageAbandoned => None,
        }
    }
}

impl<F: Display> PhaseFailure<F> {
    /// The failure of a commit, which names the failed batch. The stage of a
    /// commit returns `Ready`, so only a flush fails it.
    pub(crate) fn applied(&self) -> FlushError {
        let (batch, cause) = match self {
            Self::Batch(BatchFailure { batch, cause, .. }) => {
                (Arc::clone(batch), FlushCause::failed(cause))
            }
            Self::HeldWork { batch, cause, .. } => (Arc::from(*batch), cause.clone()),
            Self::StageRejected | Self::StageAbandoned => {
                (Arc::from("keyed state"), FlushCause::Unpublished)
            }
        };
        FlushError::Batch {
            batch,
            category: self.classify_error(),
            cause,
        }
    }
}

impl<E, O, F> AttemptError<E, O, F> {
    /// The failure of a handler that returned `error`. `failed` is the failed
    /// commit of the call, if any.
    pub(super) fn handler(error: E, failed: Option<&PhaseFailure<F>>) -> Self {
        match failed.and_then(ClassifyError::released) {
            Some(release) => Self::Released { error, release },
            None => Self::Handler(error),
        }
    }
}

impl<E: Debug, O, F: Debug> Debug for AttemptError<E, O, F> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Handler(error) | Self::Released { error, .. } => {
                f.debug_tuple("Handler").field(error).finish()
            }
            Self::Phase { failure, .. } => f
                .debug_struct("Phase")
                .field("failure", failure)
                .finish_non_exhaustive(),
        }
    }
}

impl<E: Display, O, F: Display> Display for AttemptError<E, O, F> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Handler(error) | Self::Released { error, .. } => Display::fmt(error, f),
            Self::Phase { failure, .. } => Display::fmt(failure, f),
        }
    }
}

impl<E: Error, O, F: Error + 'static> Error for AttemptError<E, O, F> {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Handler(error) | Self::Released { error, .. } => error.source(),
            Self::Phase { failure, .. } => failure.source(),
        }
    }
}

impl<E: ClassifyError, O, F> ClassifyError for AttemptError<E, O, F> {
    fn classify_error(&self) -> ErrorCategory {
        match self {
            Self::Handler(error) | Self::Released { error, .. } => error.classify_error(),
            Self::Phase { failure, .. } => failure.classify_error(),
        }
    }

    fn released(&self) -> Option<Release> {
        match self {
            Self::Handler(error) => error.released(),
            // Prosody discards an event that fails `Permanent`, so its log
            // must stay loud.
            Self::Released { error, release } => {
                (error.classify_error() != ErrorCategory::Permanent).then_some(*release)
            }
            Self::Phase { failure, .. } => failure.released(),
        }
    }
}

impl<H: ClassifyError, T: ClassifyError> ClassifyError for Cause<H, T> {
    fn classify_error(&self) -> ErrorCategory {
        match self {
            Self::Head(error) => error.classify_error(),
            Self::Tail(error) => error.classify_error(),
        }
    }
}
