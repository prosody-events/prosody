//! Error types for defer middleware.

use crate::cassandra::errors::CassandraStoreError;
use crate::consumer::event_context::BoxEventContextError;
use crate::error::{ClassifyError, ErrorCategory};
use crate::loader::KafkaLoaderError;
use crate::timers::datetime::CompactDateTimeError;
use std::convert::Infallible;
use std::error::Error as StdError;
use std::fmt::Debug;
use thiserror::Error;
use validator::ValidationErrors;

/// Result type alias for defer operations.
///
/// Wraps the standard `Result` with [`DeferError`] as the error type.
///
/// # Type Parameters
///
/// * `T` - Success value type
/// * `S` - Store error type (from `MessageDeferStore::Error`)
/// * `H` - Handler error type (from inner `FallibleHandler::Error`)
/// * `L` - Loader error type (from `MessageLoader::Error`)
/// * `K` - The completion that a rejected message carries
pub type DeferResult<T, S, H, L, K = Infallible> = Result<T, DeferError<S, H, L, K>>;

/// Errors that can occur in defer middleware operations.
///
/// Generic over store, handler, and loader error types. Timer errors use type
/// erasure.
///
/// # Type Parameters
///
/// * `S` - Store error type (from `MessageDeferStore::Error`)
/// * `H` - Handler error type (from inner `FallibleHandler::Error`)
/// * `L` - Loader error type (from `MessageLoader::Error`)
/// * `K` - The completion that a rejected message carries. The timer defer
///   layer rejects no message, so it uses [`Infallible`].
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum DeferError<S, H, L = KafkaLoaderError, K = Infallible>
where
    S: StdError + ClassifyError + Send + Sync + 'static,
    H: StdError + ClassifyError + Send,
    L: StdError + ClassifyError + Send + Sync + 'static,
    K: Debug + Send,
{
    /// Error from the underlying store implementation.
    #[error("store error: {0:#}")]
    Store(S),

    /// Error from the inner handler.
    #[error("handler error: {0:#}")]
    Handler(H),

    /// A permanent error of the inner handler for a deferred message. The
    /// completion removes the message from the queue after the event commits.
    #[error("handler error: {0:#}")]
    Rejected(H, K),

    /// Error from the timer system.
    #[error("timer error: {0:#}")]
    Timer(BoxEventContextError),

    /// Error loading message.
    #[error("loader error: {0:#}")]
    Loader(L),

    /// Error encoding/decoding compact time values.
    #[error("compact time error: {0:#}")]
    CompactTime(CompactDateTimeError),

    /// A failed step of the layer during a fire of the queue's own retry
    /// timer. The fire holds the trigger that covers the queue, so the event
    /// must never commit: Prosody retries a transient step, and abandons the
    /// event otherwise. Only [`DeferError::uncovered`] makes it.
    #[error("{0:#}")]
    Uncovered(Box<Self>),
}

/// Errors that can occur during defer middleware initialization.
#[derive(Debug, Error)]
pub enum DeferInitError {
    /// Configuration validation failed.
    #[error("invalid configuration: {0:#}")]
    Validation(#[from] ValidationErrors),

    /// `KafkaLoader` construction failed.
    #[error("failed to create kafka loader: {0:#}")]
    KafkaLoader(#[from] KafkaLoaderError),

    /// Cassandra store initialization failed.
    #[error("failed to initialize cassandra store: {0:#}")]
    CassandraStore(#[from] CassandraStoreError),
}

/// Unified error type for Cassandra-backed defer stores.
///
/// Shared by [`CassandraMessageDeferStore`], [`CassandraTimerDeferStore`], and
/// [`CassandraSegmentStore`] so the stores that make up the defer subsystem
/// speak one error type.
///
/// [`CassandraMessageDeferStore`]: crate::consumer::middleware::defer::message::store::cassandra::CassandraMessageDeferStore
/// [`CassandraTimerDeferStore`]: crate::consumer::middleware::defer::timer::store::cassandra::CassandraTimerDeferStore
/// [`CassandraSegmentStore`]: crate::consumer::middleware::defer::segment::CassandraSegmentStore
#[derive(Debug, Error)]
pub enum CassandraDeferStoreError {
    /// Error from Cassandra operations.
    #[error("cassandra error: {0:#}")]
    Cassandra(#[from] CassandraStoreError),
}

impl ClassifyError for CassandraDeferStoreError {
    fn classify_error(&self) -> ErrorCategory {
        match self {
            // Delegate Cassandra errors to their classification
            Self::Cassandra(error) => error.classify_error(),
        }
    }
}

impl<S, H, L, K> ClassifyError for DeferError<S, H, L, K>
where
    S: StdError + ClassifyError + Send + Sync + 'static,
    H: StdError + ClassifyError + Send,
    L: StdError + ClassifyError + Send + Sync + 'static,
    K: Debug + Send,
{
    /// Each error takes the category of its source. An
    /// [`Uncovered`](DeferError::Uncovered) step is transient or terminal,
    /// never permanent.
    fn classify_error(&self) -> ErrorCategory {
        match self {
            Self::Store(error) => error.classify_error(),
            Self::Handler(error) | Self::Rejected(error, _) => error.classify_error(),
            Self::Timer(error) => error.classify_error(),
            Self::Loader(error) => error.classify_error(),
            Self::CompactTime(error) => error.classify_error(),
            Self::Uncovered(step) => match step.classify_error() {
                ErrorCategory::Transient => ErrorCategory::Transient,
                ErrorCategory::Permanent | ErrorCategory::Terminal => ErrorCategory::Terminal,
            },
        }
    }
}

impl<S, H, L, K> DeferError<S, H, L, K>
where
    S: StdError + ClassifyError + Send + Sync + 'static,
    H: StdError + ClassifyError + Send,
    L: StdError + ClassifyError + Send + Sync + 'static,
    K: Debug + Send,
{
    /// Marks a failed step of the layer as a step of a fire of the queue's own
    /// retry timer. A handler error stays as it is.
    pub(in crate::consumer::middleware::defer) fn uncovered(self) -> Self {
        match self {
            Self::Handler(_) | Self::Rejected(..) | Self::Uncovered(_) => self,
            step => Self::Uncovered(Box::new(step)),
        }
    }
}

impl<S, H, L, K> From<CompactDateTimeError> for DeferError<S, H, L, K>
where
    S: StdError + ClassifyError + Send + Sync + 'static,
    H: StdError + ClassifyError + Send,
    L: StdError + ClassifyError + Send + Sync + 'static,
    K: Debug + Send,
{
    fn from(error: CompactDateTimeError) -> Self {
        Self::CompactTime(error)
    }
}

#[cfg(test)]
mod tests;
