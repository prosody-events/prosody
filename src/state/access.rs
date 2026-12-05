//! The keyed-state capability error.

use crate::batch::ApplyError;
use crate::error::{ClassifyError, ErrorCategory};
use crate::state::descriptor::StructuralIdentity;
use std::error::Error;
use thiserror::Error;

/// Error raised by keyed-state descriptor binds and the typed collection
/// handles, and re-exported from the consumer's `EventContext` capability
/// surface.
///
/// One concrete enum for the whole capability surface: store and loader
/// errors are type-erased at the boundary (message + captured
/// [`ErrorCategory`]) so the error type needs no generics.
#[derive(Debug, Error)]
pub enum StateAccessError {
    /// Keyed state is not reachable. Two paths raise it: a context that
    /// provides no keyed state, and a reader range read that reached execution
    /// with no selected source. The second path is unconstructable through the
    /// collection API.
    #[error("keyed state is unavailable on this context")]
    Unavailable,

    /// The collection name was never registered with the consumer.
    #[error("state collection {name:?} is not registered")]
    Unregistered {
        /// The descriptor's collection name.
        name: &'static str,
    },

    /// The registry holds a different identity for this name.
    #[error(
        "state collection identity mismatch: registered {stored:?}, descriptor asserts \
         {asserted:?}"
    )]
    IdentityMismatch {
        /// Identity held by the registry.
        stored: StructuralIdentity,

        /// Identity the binding descriptor asserts.
        asserted: StructuralIdentity,
    },

    /// A state handle was used while the context is shutting down or the
    /// message is cancelled.
    #[error("state access attempted on a terminated context")]
    Terminated,

    /// A state mutation was attempted after the event settled: the settlement
    /// boundary closed the session, so it no longer accepts writes (reads
    /// still answer, serving the post-settle apply hooks).
    #[error("state mutation attempted on a settled session")]
    SessionClosed,

    /// The underlying state store failed (type-erased).
    #[error("keyed-state store failed: {message}")]
    Store {
        /// Rendered store error.
        message: String,

        /// The store error's captured classification.
        category: ErrorCategory,
    },

    /// The message loader failed (type-erased).
    #[error("keyed-state message loader failed: {message}")]
    Load {
        /// Rendered loader error.
        message: String,

        /// The loader error's captured classification.
        category: ErrorCategory,
    },

    /// A mid-handler `commit()` could not flush the attempt's batch work
    /// first. See [`ApplyError`].
    #[error(transparent)]
    Apply(#[from] ApplyError),

    /// A mid-handler `commit()` while the key processes a run of messages.
    /// The run's buffer holds the writes of earlier messages, so the run
    /// processes each message again, alone, where `commit()` works.
    #[error("commit() is not available while the key processes a run of messages")]
    CommitInRun,
}

impl StateAccessError {
    /// Type-erases a store error into [`Self::Store`], capturing its
    /// classification.
    pub(crate) fn store<E>(error: &E) -> Self
    where
        E: ClassifyError + Error,
    {
        Self::store_as(error, error.classify_error())
    }

    /// Type-erases a store error into [`Self::Store`] with the given
    /// `category`.
    pub(crate) fn store_as<E: Error>(error: &E, category: ErrorCategory) -> Self {
        Self::Store {
            message: error.to_string(),
            category,
        }
    }

    /// Type-erases a loader error into [`Self::Load`], capturing its
    /// classification.
    pub(crate) fn load<E>(error: &E) -> Self
    where
        E: ClassifyError + Error,
    {
        Self::Load {
            message: error.to_string(),
            category: error.classify_error(),
        }
    }

    pub(crate) fn excised_message() -> Self {
        Self::Load {
            message: "the message has no payload".to_owned(),
            category: ErrorCategory::Permanent,
        }
    }
}

impl ClassifyError for StateAccessError {
    fn classify_error(&self) -> ErrorCategory {
        match self {
            Self::Unavailable
            | Self::Unregistered { .. }
            | Self::IdentityMismatch { .. }
            // The event settled; retrying the same op on the same session can
            // never succeed.
            | Self::SessionClosed => ErrorCategory::Permanent,
            // Aligned with the cancellation middleware: a terminated
            // context is a transient condition (retry decides). A refused
            // commit in a run splits the run, and each message retries alone.
            Self::Terminated | Self::CommitInRun => ErrorCategory::Transient,
            Self::Store { category, .. } | Self::Load { category, .. } => *category,
            Self::Apply(error) => error.classify_error(),
        }
    }
}
