//! What high-level clients read from a consumer builder before they build it.

use super::{ConsumerConfigurationBuilder, PROSODY_GROUP_ID};
use crate::util::from_env_with_fallback;
use std::env::var;
use thiserror::Error;

impl ConsumerConfigurationBuilder {
    /// Resolves only the configured mock mode.
    ///
    /// This does not build or validate unrelated consumer fields. High-level
    /// clients use it to select a concrete backend while retaining consumer
    /// configuration failures until subscription.
    pub(crate) fn configured_mock(&self) -> Result<bool, MockConfigurationError> {
        match self.mock {
            Some(mock) => Ok(mock),
            None => from_env_with_fallback("PROSODY_MOCK", false).map_err(MockConfigurationError),
        }
    }

    /// Retrieves the currently configured consumer group.
    ///
    /// Checks both the explicitly configured group ID and the environment
    /// variable.
    #[must_use]
    pub(crate) fn configured_consumer_group(&self) -> Option<String> {
        self.group_id.clone().or_else(|| var(PROSODY_GROUP_ID).ok())
    }
}

/// The `PROSODY_MOCK` environment value is not a boolean.
#[derive(Debug, Error)]
#[error("invalid mock-mode configuration: {0}")]
pub struct MockConfigurationError(String);
