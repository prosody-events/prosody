//! Error classification for the error types of the Scylla driver.

use crate::error::{ClassifyError, ErrorCategory};
use scylla::client::pager::NextPageError;
use scylla::deserialize::TypeCheckError;
use scylla::errors::{
    BadKeyspaceName, BadQuery, BrokenConnectionError, ConnectionPoolError, CqlErrorParseError,
    CqlRequestSerializationError, CqlResultParseError, DbError, DeserializationError,
    ExecutionError, IntoRowsResultError, KeyspaceStrategyError, KeyspacesMetadataError,
    MaybeFirstRowError, MetadataError, MetadataFetchError, MetadataFetchErrorKind, NewSessionError,
    NextRowError, PagerExecutionError, PeersMetadataError, PrepareError, RequestAttemptError,
    RequestError, RowsError, SchemaAgreementError, SerializationError, SingleRowError,
    TablesMetadataError, UdtMetadataError, UseKeyspaceError,
};
use scylla::frame::frame_errors::{
    ColumnSpecParseError, FrameBodyExtensionsParseError, LowLevelDeserializationError,
    ResultMetadataAndRowsCountParseError, ResultMetadataParseError, TableSpecParseError,
};
use scylla::statement::prepared::{
    PartitionKeyError, PartitionKeyExtractionError, TokenCalculationError,
};

impl ClassifyError for ConnectionPoolError {
    fn classify_error(&self) -> ErrorCategory {
        match self {
            // All variants are transient cluster/network states:
            // - Broken: connection failed, may recover when network/node
            //   restores
            // - Initializing: pool starting up, will complete shortly
            // - NodeDisabledByHostFilter: host filter may change, or other
            //   nodes may succeed
            // - _: unknown variants conservatively treated as transient
            Self::Broken { .. } | Self::Initializing | Self::NodeDisabledByHostFilter | _ => {
                ErrorCategory::Transient
            }
        }
    }
}

impl ClassifyError for RequestAttemptError {
    fn classify_error(&self) -> ErrorCategory {
        match self {
            Self::SerializationError(e) => e.classify_error(),
            Self::CqlRequestSerialization(e) => e.classify_error(),
            Self::BrokenConnectionError(e) => e.classify_error(),
            Self::BodyExtensionsParseError(e) => e.classify_error(),
            Self::CqlResultParseError(e) => e.classify_error(),
            Self::CqlErrorParseError(e) => e.classify_error(),
            Self::DbError(e, _) => e.classify_error(),

            // All remaining variants are transient driver/protocol states:
            // - UnableToAllocStreamId: resource pool exhausted, resolves as
            //   requests complete
            // - UnexpectedResponse: protocol anomaly, may resolve on
            //   reconnection
            // - RepreparedIdChanged: statement re-preparation issue, retry may
            //   succeed
            // - RepreparedIdMissingInBatch: driver state inconsistency, retry
            //   may succeed
            // - NonfinishedPagingState: protocol violation, retry may succeed
            // - _: unknown variants conservatively treated as transient
            Self::UnableToAllocStreamId
            | Self::UnexpectedResponse(_)
            | Self::RepreparedIdChanged { .. }
            | Self::RepreparedIdMissingInBatch
            | Self::NonfinishedPagingState
            | _ => ErrorCategory::Transient,
        }
    }
}

impl ClassifyError for NextPageError {
    fn classify_error(&self) -> ErrorCategory {
        match self {
            Self::PartitionKeyError(e) => e.classify_error(),
            Self::RequestFailure(e) => e.classify_error(),
            Self::ResultMetadataParseError(e) => e.classify_error(),

            // Unknown variants conservatively treated as transient
            _ => ErrorCategory::Transient,
        }
    }
}

impl ClassifyError for SchemaAgreementError {
    fn classify_error(&self) -> ErrorCategory {
        match self {
            Self::ConnectionPoolError(e) => e.classify_error(),
            Self::RequestError(e) => e.classify_error(),
            Self::TracesEventsIntoRowsResultError(e) => e.classify_error(),
            Self::SingleRowError(e) => e.classify_error(),

            // Transient cluster states during schema propagation:
            // - Timeout: schema agreement check took too long
            // - RequiredHostAbsent: host unavailable during topology check
            Self::Timeout(_) | Self::RequiredHostAbsent { .. } | _ => ErrorCategory::Transient,
        }
    }
}

impl ClassifyError for PeersMetadataError {
    fn classify_error(&self) -> ErrorCategory {
        // All variants are transient topology states (cluster initialization,
        // metadata refresh)
        match self {
            Self::EmptyPeers | Self::EmptyTokenLists | _ => ErrorCategory::Transient,
        }
    }
}

impl ClassifyError for KeyspacesMetadataError {
    fn classify_error(&self) -> ErrorCategory {
        match self {
            Self::Strategy { error, .. } => error.classify_error(),

            _ => ErrorCategory::Transient,
        }
    }
}

impl ClassifyError for UdtMetadataError {
    fn classify_error(&self) -> ErrorCategory {
        match self {
            // Schema errors require manual fix: invalid type or circular UDT
            // dependency
            Self::InvalidCqlType { .. } | Self::CircularTypeDependency => ErrorCategory::Terminal,

            _ => ErrorCategory::Transient,
        }
    }
}

impl ClassifyError for TablesMetadataError {
    fn classify_error(&self) -> ErrorCategory {
        match self {
            // Schema errors require manual fix: invalid type or unknown column
            // kind
            Self::InvalidCqlType { .. } | Self::UnknownColumnKind { .. } => ErrorCategory::Terminal,

            _ => ErrorCategory::Transient,
        }
    }
}

impl ClassifyError for NewSessionError {
    fn classify_error(&self) -> ErrorCategory {
        match self {
            // Configuration error: no nodes configured, requires adding node
            // addresses
            Self::EmptyKnownNodesList => ErrorCategory::Terminal,

            Self::MetadataError(e) => e.classify_error(),
            Self::UseKeyspaceError(e) => e.classify_error(),

            // DNS failures are transient infrastructure issues
            Self::FailedToResolveAnyHostname(_) | _ => ErrorCategory::Transient,
        }
    }
}

impl ClassifyError for UseKeyspaceError {
    fn classify_error(&self) -> ErrorCategory {
        match self {
            Self::BadKeyspaceName(e) => e.classify_error(),
            Self::RequestError(e) => e.classify_error(),

            // Protocol violations and timeouts are transient
            Self::KeyspaceNameMismatch { .. } | Self::RequestTimeout(_) | _ => {
                ErrorCategory::Transient
            }
        }
    }
}

impl ClassifyError for PrepareError {
    fn classify_error(&self) -> ErrorCategory {
        match self {
            Self::ConnectionPoolError(e) => e.classify_error(),

            // Statement preparation failures (network, topology changes, or
            // invalid CQL) Invalid CQL should be caught in testing;
            // conservatively treat as transient
            Self::AllAttemptsFailed { .. } | Self::PreparedStatementIdsMismatch | _ => {
                ErrorCategory::Transient
            }
        }
    }
}

impl ClassifyError for ExecutionError {
    fn classify_error(&self) -> ErrorCategory {
        match self {
            Self::BadQuery(e) => e.classify_error(),
            Self::PrepareError(e) => e.classify_error(),
            Self::ConnectionPoolError(e) => e.classify_error(),
            Self::LastAttemptError(e) => e.classify_error(),
            Self::UseKeyspaceError(e) => e.classify_error(),
            Self::SchemaAgreementError(e) => e.classify_error(),
            Self::MetadataError(e) => e.classify_error(),

            // Transient cluster states: no nodes available, timeouts, overload
            Self::EmptyPlan | Self::RequestTimeout(_) | _ => ErrorCategory::Transient,
        }
    }
}

impl ClassifyError for PagerExecutionError {
    fn classify_error(&self) -> ErrorCategory {
        match self {
            Self::PrepareError(e) => e.classify_error(),
            Self::SerializationError(e) => e.classify_error(),
            Self::NextPageError(e) => e.classify_error(),

            _ => ErrorCategory::Transient,
        }
    }
}

impl ClassifyError for NextRowError {
    fn classify_error(&self) -> ErrorCategory {
        match self {
            Self::NextPageError(e) => e.classify_error(),
            Self::RowDeserializationError(e) => e.classify_error(),

            _ => ErrorCategory::Transient,
        }
    }
}

impl ClassifyError for MaybeFirstRowError {
    fn classify_error(&self) -> ErrorCategory {
        match self {
            Self::TypeCheckFailed(e) => e.classify_error(),
            Self::DeserializationFailed(e) => e.classify_error(),
        }
    }
}

impl ClassifyError for IntoRowsResultError {
    fn classify_error(&self) -> ErrorCategory {
        match self {
            // Wrong result type (e.g., void instead of rows). Likely code bug
            // but could vary by query path. Conservatively treat as transient
            // for edge cases.
            Self::ResultNotRows(_) => ErrorCategory::Transient,

            Self::ResultMetadataLazyDeserializationError(e) => e.classify_error(),
        }
    }
}

impl ClassifyError for RowsError {
    fn classify_error(&self) -> ErrorCategory {
        match self {
            Self::TypeCheckFailed(e) => e.classify_error(),
        }
    }
}

impl ClassifyError for TypeCheckError {
    fn classify_error(&self) -> ErrorCategory {
        // Schema mismatch: code type expectations don't match database schema
        // Requires schema migration or code fix
        ErrorCategory::Terminal
    }
}

impl ClassifyError for MetadataError {
    fn classify_error(&self) -> ErrorCategory {
        match self {
            Self::ConnectionPoolError(e) => e.classify_error(),
            Self::FetchError(e) => e.classify_error(),
            Self::Peers(e) => e.classify_error(),
            Self::Keyspaces(e) => e.classify_error(),
            Self::Udts(e) => e.classify_error(),
            Self::Tables(e) => e.classify_error(),

            _ => ErrorCategory::Transient,
        }
    }
}

impl ClassifyError for BadQuery {
    fn classify_error(&self) -> ErrorCategory {
        match self {
            // Programming error: wrong number of bound values for prepared
            // statement Will fail for ALL messages on this code path (not
            // data-dependent)
            Self::PartitionKeyExtraction => ErrorCategory::Terminal,

            Self::SerializationError(e) => e.classify_error(),

            // Data-dependent: this message's partition key exceeds max size
            Self::ValuesTooLongForKey { .. } => ErrorCategory::Permanent,

            // Could be code bug or could vary with batch size; conservatively
            // transient
            Self::TooManyQueriesInBatchStatement(_) | _ => ErrorCategory::Transient,
        }
    }
}

impl ClassifyError for MetadataFetchError {
    fn classify_error(&self) -> ErrorCategory {
        match &self.error {
            MetadataFetchErrorKind::InvalidColumnType(e) => e.classify_error(),
            MetadataFetchErrorKind::PrepareError(e) => e.classify_error(),
            MetadataFetchErrorKind::SerializationError(e) => e.classify_error(),
            MetadataFetchErrorKind::NextRowError(e) => e.classify_error(),
            _ => ErrorCategory::Transient,
        }
    }
}

impl ClassifyError for RequestError {
    fn classify_error(&self) -> ErrorCategory {
        match self {
            Self::ConnectionPoolError(e) => e.classify_error(),
            Self::LastAttemptError(e) => e.classify_error(),

            // Transient cluster states: no nodes available, timeouts, overload
            Self::EmptyPlan | Self::RequestTimeout(_) | _ => ErrorCategory::Transient,
        }
    }
}

impl ClassifyError for SerializationError {
    fn classify_error(&self) -> ErrorCategory {
        // Data-dependent: this message has invalid values (too large, out of
        // range, etc.) Other messages with valid values will succeed
        ErrorCategory::Permanent
    }
}

impl ClassifyError for DeserializationError {
    fn classify_error(&self) -> ErrorCategory {
        // Schema mismatch: code type expectations don't match database schema
        ErrorCategory::Terminal
    }
}

impl ClassifyError for PartitionKeyError {
    fn classify_error(&self) -> ErrorCategory {
        match self {
            PartitionKeyError::PartitionKeyExtraction(e) => e.classify_error(),
            PartitionKeyError::TokenCalculation(e) => e.classify_error(),
            PartitionKeyError::Serialization(e) => e.classify_error(),

            _ => ErrorCategory::Transient,
        }
    }
}

impl ClassifyError for ResultMetadataAndRowsCountParseError {
    fn classify_error(&self) -> ErrorCategory {
        match self {
            ResultMetadataAndRowsCountParseError::ResultMetadataParseError(e) => e.classify_error(),
            ResultMetadataAndRowsCountParseError::RowsCountParseError(e) => e.classify_error(),

            _ => ErrorCategory::Transient,
        }
    }
}

impl ClassifyError for SingleRowError {
    fn classify_error(&self) -> ErrorCategory {
        match self {
            // Could be code bug or could vary with data; conservatively
            // transient
            SingleRowError::UnexpectedRowCount(_) => ErrorCategory::Transient,
            SingleRowError::TypeCheckFailed(e) => e.classify_error(),
            SingleRowError::DeserializationFailed(e) => e.classify_error(),
        }
    }
}

impl ClassifyError for BadKeyspaceName {
    fn classify_error(&self) -> ErrorCategory {
        // Configuration error: invalid keyspace name format
        ErrorCategory::Terminal
    }
}

impl ClassifyError for ResultMetadataParseError {
    fn classify_error(&self) -> ErrorCategory {
        match self {
            Self::FlagsParseError(e)
            | Self::ColumnCountParseError(e)
            | Self::PagingStateParseError(e) => e.classify_error(),
            Self::GlobalTableSpecParseError(e) => e.classify_error(),
            Self::ColumnSpecParseError(e) => e.classify_error(),

            _ => ErrorCategory::Transient,
        }
    }
}

impl ClassifyError for LowLevelDeserializationError {
    fn classify_error(&self) -> ErrorCategory {
        // Protocol frame parsing failure (network corruption, protocol
        // mismatch)
        ErrorCategory::Transient
    }
}

impl ClassifyError for TableSpecParseError {
    fn classify_error(&self) -> ErrorCategory {
        // Protocol frame parsing failure (malformed table spec)
        ErrorCategory::Transient
    }
}

impl ClassifyError for ColumnSpecParseError {
    fn classify_error(&self) -> ErrorCategory {
        // Protocol frame parsing failure (malformed column spec)
        ErrorCategory::Transient
    }
}

impl ClassifyError for CqlRequestSerializationError {
    fn classify_error(&self) -> ErrorCategory {
        // Protocol serialization failure (driver or protocol issue)
        ErrorCategory::Transient
    }
}

impl ClassifyError for BrokenConnectionError {
    fn classify_error(&self) -> ErrorCategory {
        // Network failure: connection broken during operation
        ErrorCategory::Transient
    }
}

impl ClassifyError for FrameBodyExtensionsParseError {
    fn classify_error(&self) -> ErrorCategory {
        // Protocol frame parsing failure (malformed body extensions)
        ErrorCategory::Transient
    }
}

impl ClassifyError for CqlResultParseError {
    fn classify_error(&self) -> ErrorCategory {
        // Protocol frame parsing failure (malformed RESULT frame)
        ErrorCategory::Transient
    }
}

impl ClassifyError for CqlErrorParseError {
    fn classify_error(&self) -> ErrorCategory {
        // Protocol frame parsing failure (malformed ERROR frame)
        ErrorCategory::Transient
    }
}

impl ClassifyError for DbError {
    fn classify_error(&self) -> ErrorCategory {
        match self {
            // Terminal: code bugs that require deployment to fix
            DbError::SyntaxError | DbError::Invalid => ErrorCategory::Terminal,

            // Transient: cluster/server states that may resolve on retry or
            // config change
            //
            // - AlreadyExists: Idempotent success - resource exists, operation
            //   succeeded
            // - ConfigError: Server config can be changed by operators without
            //   deployment
            // - Auth/permissions: AuthenticationError, Unauthorized -
            //   credentials/ACLs can be fixed
            // - Availability: Unavailable, Overloaded, IsBootstrapping
            // - Timeouts/failures: ReadTimeout, WriteTimeout, ReadFailure,
            //   WriteFailure
            // - Operations: FunctionFailure, TruncateError, Unprepared
            // - Protocol: ServerError, ProtocolError, RateLimitReached
            DbError::AlreadyExists { .. }
            | DbError::ConfigError
            | DbError::FunctionFailure { .. }
            | DbError::AuthenticationError
            | DbError::Unauthorized
            | DbError::Unavailable { .. }
            | DbError::Overloaded
            | DbError::IsBootstrapping
            | DbError::TruncateError
            | DbError::ReadTimeout { .. }
            | DbError::WriteTimeout { .. }
            | DbError::ReadFailure { .. }
            | DbError::WriteFailure { .. }
            | DbError::Unprepared { .. }
            | DbError::ServerError
            | DbError::ProtocolError
            | DbError::RateLimitReached { .. }
            | DbError::Other(_)
            | _ => ErrorCategory::Transient,
        }
    }
}

impl ClassifyError for KeyspaceStrategyError {
    fn classify_error(&self) -> ErrorCategory {
        // Configuration error: invalid keyspace replication strategy
        ErrorCategory::Terminal
    }
}

impl ClassifyError for PartitionKeyExtractionError {
    fn classify_error(&self) -> ErrorCategory {
        // Programming error: wrong number of bound values for prepared
        // statement Will fail for ALL messages on this code path (not
        // data-dependent)
        ErrorCategory::Terminal
    }
}

impl ClassifyError for TokenCalculationError {
    fn classify_error(&self) -> ErrorCategory {
        // Data-dependent: this message's partition key exceeds max size (65,535
        // bytes) Maps to BadQuery::ValuesTooLongForKey
        ErrorCategory::Permanent
    }
}
