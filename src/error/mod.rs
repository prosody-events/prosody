//! Error classification for retry and failure handling.
//!
//! This module provides a unified error classification system used across
//! Kafka, Cassandra, and other components to determine retry behavior.
//!
//! # Classification Rubric
//!
//! - **Terminal**: Fatal errors where the client is unusable and must shutdown.
//!   The client cannot recover; a new instance must be created.
//! - **Permanent**: Message-level issues (corruption, serialization failures,
//!   invalid data) where retrying forever won't help. Data loss is inevitable
//!   for this specific message, but the client can continue processing others.
//! - **Transient**: Everything else - errors that could be fixed by retry,
//!   waiting, configuration changes, or code changes.

use serde::Serialize;
use std::fmt::{self, Display, Formatter};
use std::sync::atomic::{AtomicBool, Ordering};
use thiserror::Error;
use tracing::Level;

pub mod kafka;

/// Logs one event at a level chosen at runtime. A tracing callsite has a
/// static level, so the macro expands to one call for each level.
macro_rules! log_at {
    ($level:expr, $($arg:tt)+) => {
        match $level {
            ::tracing::Level::ERROR => ::tracing::error!($($arg)+),
            ::tracing::Level::WARN => ::tracing::warn!($($arg)+),
            ::tracing::Level::INFO => ::tracing::info!($($arg)+),
            ::tracing::Level::DEBUG => ::tracing::debug!($($arg)+),
            _ => ::tracing::trace!($($arg)+),
        }
    };
}
pub(crate) use log_at;

/// Categorizes errors in message processing.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Serialize)]
#[cfg_attr(test, derive(strum::VariantArray))]
#[serde(rename_all = "camelCase")]
pub enum ErrorCategory {
    /// Error is temporary and recovery is possible.
    Transient,
    /// Error is permanent and irrecoverable for this message.
    Permanent,
    /// Error requires partition/client shutdown.
    Terminal,
}

impl ErrorCategory {
    /// The lowercase name that metric attributes carry.
    #[must_use]
    pub(crate) const fn label(self) -> &'static str {
        match self {
            Self::Transient => "transient",
            Self::Permanent => "permanent",
            Self::Terminal => "terminal",
        }
    }

    /// The severity rank: `Permanent`, then `Transient`, then `Terminal`.
    /// The most severe failure of several decides how Prosody treats them.
    #[must_use]
    pub(crate) const fn severity(self) -> u8 {
        match self {
            Self::Permanent => 0,
            Self::Transient => 1,
            Self::Terminal => 2,
        }
    }
}

/// Why a consumer gave up a partition although nothing failed.
///
/// The next owner of the partition continues from the last committed offset,
/// so an operator has nothing to fix.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Release {
    /// Kafka moved the partition to another consumer.
    Rebalance,
    /// The consumer shuts down.
    Shutdown,
}

/// Defines methods for classifying errors.
pub trait ClassifyError {
    /// Classifies the error into a specific `ErrorCategory`.
    fn classify_error(&self) -> ErrorCategory;

    /// Returns `true` if the error is classified as `ErrorCategory::Transient`.
    fn is_recoverable(&self) -> bool {
        matches!(self.classify_error(), ErrorCategory::Transient)
    }

    /// Returns the release of the partition that caused this error. `None`
    /// means a real failure or an unknown cause, and Prosody then alerts.
    ///
    /// An error that wraps another error must return the result of that
    /// error. The method changes only logs, never how Prosody treats an error.
    fn released(&self) -> Option<Release> {
        None
    }
}

/// Raises one alert for a failure that does not heal by itself.
///
/// A [`Transient`](ErrorCategory::Transient) failure heals by itself, so it
/// logs at warn. The first failure of another category logs at error. Later
/// failures log at warn.
#[derive(Debug, Default)]
pub(crate) struct RetryAlert(AtomicBool);

/// The wire discriminants, for formats that carry a category between processes.
///
/// **Zero is reserved and no category claims it.** Protobuf decodes a missing
/// `int32` field as `0`, so an omitted category reads as malformed rather than
/// as a silent [`Transient`](ErrorCategory::Transient).
///
/// **Four is reserved too.** A peer response frame gives `4` to a successful
/// result, and reads that discriminant before it consults this mapping. So a
/// category numbered `4` here would decode as a success. Give the next category
/// `5`.
impl From<ErrorCategory> for i32 {
    fn from(category: ErrorCategory) -> Self {
        match category {
            ErrorCategory::Transient => 1,
            ErrorCategory::Permanent => 2,
            ErrorCategory::Terminal => 3,
        }
    }
}

impl TryFrom<i32> for ErrorCategory {
    type Error = UnknownErrorCategory;

    fn try_from(value: i32) -> Result<Self, UnknownErrorCategory> {
        match value {
            1 => Ok(Self::Transient),
            2 => Ok(Self::Permanent),
            3 => Ok(Self::Terminal),
            other => Err(UnknownErrorCategory(other)),
        }
    }
}

impl Release {
    /// The level of a log about work that stopped: debug after a `release`,
    /// which one warning already reports, or else `failure`.
    pub(crate) fn level(release: Option<Self>, failure: Level) -> Level {
        release.map_or(failure, |_| Level::DEBUG)
    }
}

impl Display for Release {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Rebalance => "Kafka moved this partition to another consumer",
            Self::Shutdown => "this consumer is shutting down",
        })
    }
}

impl RetryAlert {
    /// An alert that no failure raised.
    pub(crate) const fn new() -> Self {
        Self(AtomicBool::new(false))
    }

    /// Returns the level for a failure in `category`.
    pub(crate) fn level(&self, category: ErrorCategory) -> Level {
        if category == ErrorCategory::Transient {
            Level::WARN
        } else {
            self.once()
        }
    }

    /// Returns the error level for the first call and the warn level for each
    /// later call.
    pub(crate) fn once(&self) -> Level {
        if self.0.swap(true, Ordering::Relaxed) {
            Level::WARN
        } else {
            Level::ERROR
        }
    }
}

/// A wire discriminant naming no [`ErrorCategory`].
#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
#[error("unknown error category discriminant: {0}")]
pub struct UnknownErrorCategory(pub i32);

#[cfg(test)]
mod tests;
