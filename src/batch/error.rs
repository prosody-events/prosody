//! The errors of batch access, of a mid-handler commit, and of the end of an
//! attempt.

use crate::error::{ClassifyError, ErrorCategory};
use std::error::Error;
use std::fmt::{self, Debug, Display, Formatter};
use thiserror::Error;

/// A batch access that Prosody refused. Every variant is `Transient`, so a
/// setup mistake cannot drop a message.
#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
pub enum HoldError {
    /// The handler call that owns the context already returned.
    #[error(
        "the handler call of this context already returned. Await all work that uses a batch \
         before the handler returns."
    )]
    Terminated,

    /// The subscription did not register the handle, or the context has no
    /// batch support, as in direct mode.
    #[error(
        "the subscription of this context did not register the batch. Use the handle that \
         subscribe_with gave to this subscription."
    )]
    Unregistered,

    /// A guard of the attempt is alive. The call fails at once, because the
    /// task would wait for itself. During a mid-handler `commit()`, a call
    /// from another branch of the handler also fails with it.
    #[error(
        "a guard of the batch is still alive in this attempt. Drop the guard before the next \
         access."
    )]
    Busy,
}

/// A failed [`batch_async`](crate::consumer::event_context::EventContext::batch_async)
/// access.
#[derive(Debug, Error)]
pub enum OpenError<E> {
    /// Prosody refused the access.
    #[error(transparent)]
    Hold(#[from] HoldError),

    /// The factory failed to open the object. It keeps the factory error's
    /// category.
    #[error(transparent)]
    Open(E),
}

/// A mid-handler `commit()` that could not flush the attempt's batch objects
/// first. It wrote nothing.
#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
pub enum ApplyError {
    /// A guard of the batch is alive, so its object cannot flush.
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
#[derive(Debug)]
pub enum PhaseFailure<F> {
    /// A batch method failed.
    Batch(BatchFailure<F>),

    /// The store rejected the stage of keyed state, and an object of the
    /// attempt prepares. The rejection is the "no" vote of keyed state.
    StageRejected,

    /// Shutdown stopped the stage of keyed state.
    StageAbandoned,

    /// A guard of the batch was alive when the handler returned.
    Lent {
        /// The batch type.
        batch: &'static str,
    },
}

/// A failed batch method.
#[derive(Debug)]
pub struct BatchFailure<F> {
    /// The batch type.
    pub batch: &'static str,

    /// The method that failed.
    pub method: Method,

    /// The error's category. An error after the cancel signal fired is
    /// `Transient`, because its result is unknown.
    pub category: ErrorCategory,

    /// The batch error.
    pub cause: F,
}

/// The error of the leaf: the handler's error, or a failure at the end of a
/// successful call. The second variant keeps the call's output for the
/// `after_abort` hook.
pub enum AttemptError<E, O, F> {
    /// The handler failed. Nothing staged or flushed.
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
#[derive(Debug)]
pub enum Cause<H, T> {
    /// The error of the first definition.
    Head(H),
    /// The error of a later definition.
    Tail(T),
}

impl ClassifyError for HoldError {
    fn classify_error(&self) -> ErrorCategory {
        ErrorCategory::Transient
    }
}

impl<E: ClassifyError> ClassifyError for OpenError<E> {
    fn classify_error(&self) -> ErrorCategory {
        match self {
            Self::Hold(error) => error.classify_error(),
            Self::Open(error) => error.classify_error(),
        }
    }
}

impl ClassifyError for ApplyError {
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

impl<F: Display> Display for PhaseFailure<F> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Batch(failure) => write!(
                f,
                "{} of batch {} failed: {}",
                failure.method, failure.batch, failure.cause
            ),
            Self::StageRejected => f.write_str(
                "the store rejected the keyed-state changes, so no prepared batch flushed",
            ),
            Self::StageAbandoned => f.write_str("shutdown stopped the stage of the keyed state"),
            Self::Lent { batch } => write!(
                f,
                "a guard of batch {batch} was still alive when the handler returned"
            ),
        }
    }
}

impl<F: Error + 'static> Error for PhaseFailure<F> {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Batch(failure) => Some(&failure.cause),
            Self::StageRejected | Self::StageAbandoned | Self::Lent { .. } => None,
        }
    }
}

impl<F> ClassifyError for PhaseFailure<F> {
    fn classify_error(&self) -> ErrorCategory {
        match self {
            Self::Batch(failure) => failure.category,
            Self::StageRejected => ErrorCategory::Permanent,
            Self::StageAbandoned => ErrorCategory::Terminal,
            Self::Lent { .. } => ErrorCategory::Transient,
        }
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

impl<H: Display, T: Display> Display for Cause<H, T> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Head(error) => Display::fmt(error, f),
            Self::Tail(error) => Display::fmt(error, f),
        }
    }
}

impl<H: Error, T: Error> Error for Cause<H, T> {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Head(error) => error.source(),
            Self::Tail(error) => error.source(),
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
