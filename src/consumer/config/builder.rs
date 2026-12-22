//! What high-level clients read from a consumer builder before they build it.

use super::{
    ConsumerConfiguration, ConsumerConfigurationBuilder, ConsumerConfigurationBuilderError,
    PROSODY_GROUP_ID,
};
use crate::KafkaCluster;
use std::env::var;

impl ConsumerConfigurationBuilder {
    /// Apply this consumer's settings to the client's Kafka cluster.
    ///
    /// # Errors
    ///
    /// A required setting is missing or an environment value is invalid.
    pub fn build(
        &self,
        kafka: &KafkaCluster,
    ) -> Result<ConsumerConfiguration, ConsumerConfigurationBuilderError> {
        Self {
            kafka: Some(kafka.clone()),
            ..self.clone()
        }
        .finish()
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
