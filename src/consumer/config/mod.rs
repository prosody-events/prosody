//! Consumer and mode configuration, including shared keyed-state and dedup
//! settings.

mod assignor;
mod bounds;
mod consumer;
mod modes;
pub(crate) mod startup;
mod transactional;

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
pub(crate) use transactional::decision_limits;
pub use transactional::{CallLimitError, TransactionalLimitError, TransactionalSendLimits};

/// Environment variable name for the Kafka consumer group ID.
const PROSODY_GROUP_ID: &str = "PROSODY_GROUP_ID";

#[cfg(test)]
mod tests;
