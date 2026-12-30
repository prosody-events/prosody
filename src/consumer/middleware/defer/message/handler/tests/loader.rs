//! Failable loader wrapper for property testing.
//!
//! Wraps [`MemoryLoader`] and allows single-shot failure injection
//! based on trace specifications.

use crate::consumer::decode::DecodedRecord;
use crate::consumer::message::ConsumerRecord;
use crate::error::{ClassifyError, ErrorCategory};
use crate::loader::{MemoryLoader, MemoryLoaderError, MessageLoader};
use crate::{Key, Offset, Partition, Topic};
use parking_lot::Mutex;
use serde_json::Value;
use std::future::pending;
use std::sync::Arc;
use thiserror::Error;
use tokio::sync::Notify;

// ============================================================================
// Types
// ============================================================================

/// Failure mode for injection.
#[derive(Clone, Copy, Debug)]
pub enum LoaderFailureType {
    /// Injected permanent failure (message unrecoverable).
    Permanent,
    /// Injected transient failure (retry may succeed).
    Transient,
}

// ============================================================================
// FailableLoader
// ============================================================================

/// Wrapper that injects failures into loader operations.
///
/// Wraps a [`MemoryLoader`] and allows single-shot failure injection.
/// After a failure is returned, the failure mode is cleared (single-shot
/// semantics to prevent state leakage between test events).
#[derive(Clone)]
pub struct FailableLoader {
    inner: MemoryLoader<Value>,
    pub(crate) stall: Option<(Offset, Arc<Notify>)>,
    next_failure: Arc<Mutex<Option<LoaderFailureType>>>,
}

impl FailableLoader {
    /// Creates a new failable loader wrapping the given memory loader.
    #[must_use]
    pub fn new(inner: MemoryLoader<Value>) -> Self {
        Self {
            inner,
            stall: None,
            next_failure: Arc::new(Mutex::new(None)),
        }
    }

    /// Configure next load to fail with given type.
    ///
    /// Cleared after one use (single-shot semantics).
    pub fn set_next_failure(&self, failure: Option<LoaderFailureType>) {
        *self.next_failure.lock() = failure;
    }

    /// Delegate `store_message` to inner loader.
    pub fn store_message(
        &self,
        topic: Topic,
        partition: Partition,
        offset: Offset,
        key: Key,
        payload: Value,
    ) {
        self.inner
            .store_message(topic, partition, offset, key, payload);
    }
}

impl MessageLoader for FailableLoader {
    type Error = FailableLoaderError;
    type Payload = Value;

    async fn load_message(
        &self,
        topic: Topic,
        partition: Partition,
        offset: Offset,
    ) -> Result<ConsumerRecord<Value>, Self::Error> {
        // Check for injected failure (single-shot: take clears it)
        if let Some(failure) = self.next_failure.lock().take() {
            return Err(match failure {
                LoaderFailureType::Permanent => FailableLoaderError::Permanent,
                LoaderFailureType::Transient => FailableLoaderError::Transient,
            });
        }
        // Delegate to inner loader
        self.inner
            .load_message(topic, partition, offset)
            .await
            .map_err(FailableLoaderError::Inner)
    }

    async fn try_load_message(
        &self,
        topic: Topic,
        partition: Partition,
        offset: Offset,
    ) -> Result<ConsumerRecord<Value>, Self::Error> {
        if let Some((blocked, entered)) = &self.stall
            && *blocked == offset
        {
            entered.notify_one();
            return pending().await;
        }
        self.inner
            .try_load_message(topic, partition, offset)
            .await
            .map_err(FailableLoaderError::Inner)
    }

    fn cache_record(&self, record: DecodedRecord<Value>) -> impl Future<Output = ()> + Send {
        self.inner.cache_record(record)
    }
}

// ============================================================================
// Errors
// ============================================================================

/// Errors from failable loader.
#[derive(Clone, Debug, Error)]
pub enum FailableLoaderError {
    /// Injected permanent failure (message unrecoverable).
    #[error("injected permanent failure")]
    Permanent,

    /// Injected transient failure (retry may succeed).
    #[error("injected transient failure")]
    Transient,

    /// Error from inner loader.
    #[error("inner loader error: {0:#}")]
    Inner(#[from] MemoryLoaderError),
}

impl ClassifyError for FailableLoaderError {
    fn classify_error(&self) -> ErrorCategory {
        match self {
            Self::Permanent => ErrorCategory::Permanent,
            Self::Transient => ErrorCategory::Transient,
            Self::Inner(e) => e.classify_error(),
        }
    }
}
