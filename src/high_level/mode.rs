//! Operational modes for the Prosody client.
//!
//! This module defines the `Mode` enum to represent different processing modes,
//! along with methods for displaying and parsing modes. It also includes
//! constants for mode strings and a custom error type for handling mode-related
//! errors.

use std::fmt;
use std::fmt::{Display, Formatter};
use std::str::FromStr;
use thiserror::Error;

/// String constant for pipeline mode.
pub const PIPELINE_MODE: &str = "pipeline";

/// String constant for low-latency mode.
pub const LOW_LATENCY_MODE: &str = "low-latency";

/// String constant for best-effort mode.
pub const BEST_EFFORT_MODE: &str = "best-effort";

/// Operational modes for the Prosody client.
#[derive(Copy, Clone, Debug, Default, Eq, PartialEq)]
pub enum Mode {
    /// Pipeline mode for standard processing.
    #[default]
    Pipeline,
    /// Low-latency mode for faster processing with potential trade-offs.
    LowLatency,
    /// Best-effort mode for development or when messages can be discarded when
    /// processing fails.
    BestEffort,
}

impl Display for Mode {
    /// Formats the `Mode` as a string.
    fn fmt(&self, f: &mut Formatter) -> fmt::Result {
        match self {
            Mode::Pipeline => f.write_str(PIPELINE_MODE),
            Mode::LowLatency => f.write_str(LOW_LATENCY_MODE),
            Mode::BestEffort => f.write_str(BEST_EFFORT_MODE),
        }
    }
}

impl FromStr for Mode {
    type Err = ModeError;

    /// Parses a string slice into a `Mode`, returning
    /// [`ModeError::UnknownMode`] if it doesn't match a known mode string.
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            PIPELINE_MODE => Ok(Mode::Pipeline),
            LOW_LATENCY_MODE => Ok(Mode::LowLatency),
            BEST_EFFORT_MODE => Ok(Mode::BestEffort),
            unknown => Err(ModeError::UnknownMode(unknown.to_owned())),
        }
    }
}

/// Errors that can occur during mode operations.
#[derive(Debug, Error)]
pub enum ModeError {
    /// Error when an unknown mode string is provided.
    #[error("unknown mode: '{0:#}'")]
    UnknownMode(String),
}
