//! Error types for defer middleware.

use crate::cassandra::errors::CassandraStoreError;
use crate::consumer::event_context::BoxEventContextError;
use crate::consumer::middleware::defer::timer::replacement::ReplacementError;
use crate::consumer::middleware::defer::timer::store::TimerConflict;
use crate::error::{ClassifyError, ErrorCategory};
use crate::loader::KafkaLoaderError;
use crate::timers::datetime::CompactDateTimeError;
use std::error::Error as StdError;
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
pub type DeferResult<T, S, H, L> = Result<T, DeferError<S, H, L>>;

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
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum DeferError<S, H, L = KafkaLoaderError>
where
    S: StdError + ClassifyError + Send + Sync + 'static,
    H: StdError + ClassifyError + Send,
    L: StdError + ClassifyError + Send + Sync + 'static,
{
    /// Error from the underlying store implementation.
    #[error("store error: {0:#}")]
    Store(S),

    /// Error from the inner handler.
    #[error("handler error: {0:#}")]
    Handler(H),

    /// Error from the timer system.
    #[error("timer error: {0:#}")]
    Timer(BoxEventContextError),

    /// Error loading message.
    #[error("loader error: {0:#}")]
    Loader(L),

    /// Error encoding/decoding compact time values.
    #[error("compact time error: {0:#}")]
    CompactTime(CompactDateTimeError),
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

    /// The timer store cannot verify the selected delivery.
    #[error(transparent)]
    Timer(#[from] TimerConflict),
}

impl ClassifyError for CassandraDeferStoreError {
    fn classify_error(&self) -> ErrorCategory {
        match self {
            // Delegate Cassandra errors to their classification
            Self::Cassandra(error) => error.classify_error(),
            Self::Timer(error) => error.classify_error(),
        }
    }
}

impl<S, H, L> ClassifyError for DeferError<S, H, L>
where
    S: StdError + ClassifyError + Send + Sync + 'static,
    H: StdError + ClassifyError + Send,
    L: StdError + ClassifyError + Send + Sync + 'static,
{
    fn classify_error(&self) -> ErrorCategory {
        match self {
            // Delegate to inner error classifications
            Self::Store(error) => error.classify_error(),
            Self::Handler(error) => error.classify_error(),
            Self::Timer(error) => error.classify_error(),
            Self::Loader(error) => error.classify_error(),
            Self::CompactTime(error) => error.classify_error(),
        }
    }
}

impl<S, H, L> From<CompactDateTimeError> for DeferError<S, H, L>
where
    S: StdError + ClassifyError + Send + Sync + 'static,
    H: StdError + ClassifyError + Send,
    L: StdError + ClassifyError + Send + Sync + 'static,
{
    fn from(error: CompactDateTimeError) -> Self {
        Self::CompactTime(error)
    }
}

#[cfg(test)]
mod tests;

/// Errors from timer defer context operations.
#[derive(Debug, Error)]
pub enum TimerDeferContextError<CE, SE> {
    /// The callback or event ended before the timer call could start.
    #[error("the timer context has ended")]
    Terminated,

    /// The reload cannot determine the next eligible tag.
    #[error(transparent)]
    Replacement(ReplacementError<SE>),

    /// Error from inner context operations.
    #[error("context error: {0}")]
    Context(#[source] CE),

    /// Error from timer defer store operations.
    #[error("store error: {0}")]
    Store(#[source] SE),
}

impl<CE, SE> ClassifyError for TimerDeferContextError<CE, SE>
where
    CE: ClassifyError,
    SE: ClassifyError,
{
    fn classify_error(&self) -> ErrorCategory {
        match self {
            Self::Terminated => ErrorCategory::Permanent,
            Self::Replacement(_) => ErrorCategory::Terminal,
            Self::Context(e) => e.classify_error(),
            Self::Store(e) => e.classify_error(),
        }
    }
}
