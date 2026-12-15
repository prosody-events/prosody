//! Error types and classification for Cassandra operations.
//!
//! This module defines error types for Cassandra store operations and
//! implements error classification for retry logic. Errors are classified as:
//!
//! - **Terminal**: Programming bugs or configuration errors that won't resolve
//!   without code/config changes. Requires process restart or deployment.
//! - **Permanent**: Data-dependent failures specific to this message. Other
//!   messages will succeed. Message should be dropped or moved to dead letter
//!   queue.
//! - **Transient**: Network, timeout, or cluster state issues that may resolve
//!   on retry. Retry with backoff recommended.

use crate::cassandra::TtlError;
use crate::cassandra::migrator::MigrationError;
use crate::error::{ClassifyError, ErrorCategory};
use scylla::deserialize::TypeCheckError;
use scylla::errors::{
    DeserializationError, ExecutionError, IntoRowsResultError, MaybeFirstRowError, NewSessionError,
    NextRowError, PagerExecutionError, PrepareError, RowsError, UseKeyspaceError,
};
use thiserror::Error;
use validator::ValidationErrors;

mod driver;

/// Error type for Cassandra store operations.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum CassandraStoreError {
    /// Expected integer type but got something else.
    #[error("expected integer type")]
    IntExpected,

    /// Expected tinyint type but got something else.
    #[error("expected tinyint type")]
    TinyIntExpected,

    /// The retention is outside the range that
    /// [`Ttl`](crate::cassandra::Ttl) accepts.
    #[error("invalid retention: {0:#}")]
    Retention(#[from] TtlError),

    /// Failed to create Cassandra session.
    #[error("Failed to create session: {0:#}")]
    Session(Box<NewSessionError>),

    /// Schema migration failed.
    #[error(transparent)]
    Migration(#[from] MigrationError),

    /// Failed to set keyspace.
    #[error("Failed to set keyspace: {0:#}")]
    UseKeyspace(Box<UseKeyspaceError>),

    /// Failed to prepare statement.
    #[error("Failed to prepare statement: {0:#}")]
    Prepare(Box<PrepareError>),

    /// Failed to execute statement.
    #[error("Failed to execute statement: {0:#}")]
    Execution(Box<ExecutionError>),

    /// Failed to retrieve the next page.
    #[error("Failed to retrieve the next page: {0:#}")]
    PageExecution(Box<PagerExecutionError>),

    /// Failed to retrieve the next row.
    #[error("Failed to retrieve the next row: {0:#}")]
    NextRow(Box<NextRowError>),

    /// Failed to retrieve the first row.
    #[error("Failed to retrieve the first row: {0:#}")]
    MaybeFirstRow(Box<MaybeFirstRowError>),

    /// Failed to get rows.
    #[error("Failed to get rows: {0:#}")]
    IntoRows(Box<IntoRowsResultError>),

    /// Rows error.
    #[error("Rows error: {0:#}")]
    Rows(Box<RowsError>),

    /// Invalid column type.
    #[error("Invalid type: {0:#}")]
    TypeCheck(Box<TypeCheckError>),

    /// A row failed to deserialize while iterating an unpaged result — the
    /// per-row error of `QueryRowsResult::rows`, distinct from the paged
    /// [`NextRow`](Self::NextRow) error the streaming path surfaces.
    #[error("Failed to deserialize row: {0:#}")]
    Deserialization(Box<DeserializationError>),

    /// The Cassandra configuration is invalid.
    #[error("a Cassandra setting is invalid: {0:#}")]
    Configuration(#[from] ValidationErrors),
}

impl From<NewSessionError> for CassandraStoreError {
    fn from(error: NewSessionError) -> Self {
        Self::Session(Box::new(error))
    }
}

impl From<UseKeyspaceError> for CassandraStoreError {
    fn from(error: UseKeyspaceError) -> Self {
        Self::UseKeyspace(Box::new(error))
    }
}

impl From<PrepareError> for CassandraStoreError {
    fn from(error: PrepareError) -> Self {
        Self::Prepare(Box::new(error))
    }
}

impl From<ExecutionError> for CassandraStoreError {
    fn from(error: ExecutionError) -> Self {
        Self::Execution(Box::new(error))
    }
}

impl From<PagerExecutionError> for CassandraStoreError {
    fn from(error: PagerExecutionError) -> Self {
        Self::PageExecution(Box::new(error))
    }
}

impl From<NextRowError> for CassandraStoreError {
    fn from(error: NextRowError) -> Self {
        Self::NextRow(Box::new(error))
    }
}

impl From<MaybeFirstRowError> for CassandraStoreError {
    fn from(error: MaybeFirstRowError) -> Self {
        Self::MaybeFirstRow(Box::new(error))
    }
}

impl From<IntoRowsResultError> for CassandraStoreError {
    fn from(error: IntoRowsResultError) -> Self {
        Self::IntoRows(Box::new(error))
    }
}

impl From<RowsError> for CassandraStoreError {
    fn from(error: RowsError) -> Self {
        Self::Rows(Box::new(error))
    }
}

impl From<TypeCheckError> for CassandraStoreError {
    fn from(error: TypeCheckError) -> Self {
        Self::TypeCheck(Box::new(error))
    }
}

impl From<DeserializationError> for CassandraStoreError {
    fn from(error: DeserializationError) -> Self {
        Self::Deserialization(Box::new(error))
    }
}

impl ClassifyError for CassandraStoreError {
    fn classify_error(&self) -> ErrorCategory {
        match self {
            // A schema mismatch or an invalid configuration. A retry cannot
            // fix either one.
            Self::IntExpected
            | Self::TinyIntExpected
            | Self::Retention(_)
            | Self::Configuration(_) => ErrorCategory::Terminal,
            Self::Session(e) => e.classify_error(),
            Self::Migration(e) => e.classify_error(),
            Self::UseKeyspace(e) => e.classify_error(),
            Self::Prepare(e) => e.classify_error(),
            Self::Execution(e) => e.classify_error(),
            Self::PageExecution(e) => e.classify_error(),
            Self::NextRow(e) => e.classify_error(),
            Self::MaybeFirstRow(e) => e.classify_error(),
            Self::IntoRows(e) => e.classify_error(),
            Self::Rows(e) => e.classify_error(),
            Self::TypeCheck(e) => e.classify_error(),
            Self::Deserialization(e) => e.classify_error(),
        }
    }
}

// ClassifyError implementations for external scylla error types
