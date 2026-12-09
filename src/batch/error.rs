//! The errors of a batch definition, of batch access, of a mid-handler
//! commit, and of the end of an attempt.

use super::set::{MAX_DEFINITIONS, MAX_PLACES};
use crate::error::{ClassifyError, ErrorCategory};
use humantime::format_duration;
use std::error::Error;
use std::fmt::{self, Debug, Display, Formatter};
use std::time::Duration;
use thiserror::Error;

/// A batch definition that Prosody refused.
#[derive(Clone, Debug, Eq, Error, PartialEq)]
pub enum BatchConfigurationError {
    /// The linger is above the flush budget.
    #[error(
        "the linger {} of a batch is above its flush budget {}. The flush budget is a quarter of the \
         smaller of two values: PROSODY_TIMEOUT, and PROSODY_STALL_THRESHOLD less PROSODY_TIMEOUT. \
         Use a shorter linger, or increase those two settings.",
        format_duration(*linger),
        format_duration(*budget)
    )]
    LingerTooLong {
        /// The linger of the definition.
        linger: Duration,
        /// The flush budget.
        budget: Duration,
    },

    /// A definition has a linger, and its subscription has fewer than two
    /// member places.
    #[error(
        "a batch has a linger, and the number of member places of its subscription is {places}. A \
         shared flush needs at least 2 places. The member places are the smallest of \
         {MAX_PLACES}, half of PROSODY_MAX_CONCURRENCY, and half of PROSODY_MAX_UNCOMMITTED. Set \
         PROSODY_MAX_CONCURRENCY and PROSODY_MAX_UNCOMMITTED to at least 4, or remove the linger."
    )]
    TooFewPlaces {
        /// The member places of the subscription.
        places: usize,
    },

    /// A batch class or object of a language client lacks a method that its
    /// definition needs.
    #[error(transparent)]
    MissingMethod(#[from] MissingMethod),

    /// A language client gave a batch limit of zero.
    #[error("the limit of a batch is 0. Give a limit of at least 1, or remove the limit.")]
    ZeroLimit,

    /// A language client gave an option that no batch has.
    #[error(
        "Prosody does not know the batch option {key}. The batch options are linger and limit."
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

    /// The definition has a linger, and the class or object has no `merge`.
    #[error(
        "a batch of a language client has a linger and no merge method. Add a merge method, or \
         remove the linger."
    )]
    Merge,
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

    /// A guard of the attempt is alive. The call fails immediately, because
    /// the task would wait for itself.
    ///
    /// During a `commit()`, a call to a batch that the commit flushes also
    /// fails with it. This includes a call from another task of the handler.
    ///
    /// A commit that the handler dropped still flushes to its end, and an
    /// access to its objects fails until then. A guard that the handler takes
    /// after that drop can fail the attempt, because the flush can start
    /// later.
    #[error(
        "a guard of the batch is still alive in this attempt. Drop the guard before the next \
         access."
    )]
    Busy,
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
pub enum BatchOpenError<E> {
    /// Prosody refused the access.
    #[error(transparent)]
    Access(#[from] BatchAccessError),

    /// The factory failed to open the object. It keeps the factory error's
    /// category.
    #[error(transparent)]
    Open(E),
}

/// A `commit()` that could not flush the attempt's batch work first. It wrote
/// no keyed state. Prosody can already have written some held work. The
/// attempt fails with it.
#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
pub enum FlushError {
    /// A guard of the batch is alive, so its object cannot flush. This is
    /// the commit's form of [`BatchAccessError::Busy`]. It names the batch,
    /// because a commit flushes all the objects of the attempt.
    #[error("a guard of batch {batch} is still alive, so the commit cannot flush it")]
    Busy {
        /// The batch type.
        batch: &'static str,
    },

    /// A phase of the batch failed. It keeps the failure's category.
    #[error("batch {batch} failed to flush before the commit")]
    Batch {
        /// The batch type.
        batch: &'static str,

        /// The category of the failure.
        category: ErrorCategory,
    },
}

/// The batch method of a failed step.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Method {
    /// The prepare in phase 1.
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

    /// The store rejected the stage of keyed state, and an object of the
    /// attempt prepares. Keyed state cannot commit, so no prepared batch
    /// flushes.
    #[error("the store rejected the keyed-state changes, so no prepared batch flushed")]
    StageRejected,

    /// Shutdown stopped the stage of keyed state.
    #[error("shutdown stopped the stage of the keyed state")]
    StageAbandoned,

    /// A flush of the held sends or the held timers failed. It keeps the
    /// failure's category.
    #[error("the held work of {batch} failed to flush")]
    HeldWork {
        /// The name of Prosody's batch.
        batch: &'static str,

        /// The category of the failure.
        category: ErrorCategory,
    },

    /// A guard of the batch was alive at a `commit()` or when the handler
    /// returned.
    #[error("a guard of batch {batch} was alive at a commit or when the handler returned")]
    GuardAlive {
        /// The batch type.
        batch: &'static str,
    },
}

/// A failed batch method.
#[derive(Debug, Error)]
#[error("{method} of batch {batch} failed: {cause}")]
pub struct BatchFailure<F> {
    /// The batch type.
    pub batch: &'static str,

    /// The method that failed.
    pub method: Method,

    /// The error's category. See [`Signal`](super::Signal) for an error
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

impl<E: ClassifyError> ClassifyError for BatchOpenError<E> {
    fn classify_error(&self) -> ErrorCategory {
        match self {
            Self::Access(error) => error.classify_error(),
            Self::Open(error) => error.classify_error(),
        }
    }
}

impl ClassifyError for FlushError {
    fn classify_error(&self) -> ErrorCategory {
        match self {
            Self::Busy { .. } => ErrorCategory::Transient,
            Self::Batch { category, .. } => *category,
        }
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
            Self::GuardAlive { .. } => ErrorCategory::Transient,
        }
    }
}

impl<F> PhaseFailure<F> {
    /// The failure of a commit, which names the failed batch. The stage of a
    /// commit returns `Ready`, so only a flush or a live guard fails it.
    pub(crate) fn applied(&self) -> FlushError {
        let category = self.classify_error();
        let batch = match self {
            Self::GuardAlive { batch } => return FlushError::Busy { batch },
            Self::Batch(BatchFailure { batch, .. }) | Self::HeldWork { batch, .. } => *batch,
            Self::StageRejected | Self::StageAbandoned => "keyed state",
        };
        FlushError::Batch { batch, category }
    }
}

impl<E: Debug, O, F: Debug> Debug for AttemptError<E, O, F> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Handler(error) => f.debug_tuple("Handler").field(error).finish(),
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
            Self::Handler(error) => Display::fmt(error, f),
            Self::Phase { failure, .. } => Display::fmt(failure, f),
        }
    }
}

impl<E: Error, O, F: Error + 'static> Error for AttemptError<E, O, F> {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Handler(error) => error.source(),
            Self::Phase { failure, .. } => failure.source(),
        }
    }
}

impl<E: ClassifyError, O, F> ClassifyError for AttemptError<E, O, F> {
    fn classify_error(&self) -> ErrorCategory {
        match self {
            Self::Handler(error) => error.classify_error(),
            Self::Phase { failure, .. } => failure.classify_error(),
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
