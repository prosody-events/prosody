//! Consumer and mode configuration, including shared keyed-state and dedup
//! settings.

mod assignor;
mod bounds;
mod consumer;
mod modes;
pub(crate) mod startup;
mod transactional;

pub use crate::batch::CallLimitError;
pub use assignor::{Assignor, ParseAssignorError};
pub(crate) use bounds::MAX_UNCOMMITTED;
pub use consumer::{
    ConsumerConfiguration, ConsumerConfigurationBuilder, ConsumerConfigurationBuilderError,
    MockConfigurationError,
};
pub use modes::{
    CommonConfiguration, ConsumerSetup, LowLatencyMiddlewareConfiguration,
    PipelineMiddlewareConfiguration,
};
pub(crate) use modes::{TransactionalProducer, TypedConsumerSetup};
pub use startup::StartupError;
pub use transactional::{TransactionalLimitError, TransactionalSendLimits};
pub(crate) use transactional::{check_sends, decision_limits};

/// Environment variable name for the Kafka consumer group ID.
const PROSODY_GROUP_ID: &str = "PROSODY_GROUP_ID";

#[cfg(test)]
mod tests;
