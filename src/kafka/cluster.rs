//! The Kafka cluster shared by all components of a client.

use crate::MOCK_CLUSTER;
use crate::util::{from_env_with_fallback, from_optional_vec_env};
use std::slice;
use std::sync::Arc;
use thiserror::Error;

/// One Kafka cluster for the producer, consumer, readers and telemetry.
///
/// All bootstrap servers must belong to the same cluster. Prosody does
/// not query cluster IDs to verify the deployment.
#[derive(Clone, Debug)]
pub struct KafkaCluster(Cluster);

#[derive(Clone, Debug)]
enum Cluster {
    Brokers(Arc<[String]>),
    Mock,
}

impl KafkaCluster {
    /// Select a live cluster by its bootstrap servers.
    ///
    /// # Errors
    ///
    /// An empty list or an empty server name is invalid.
    pub fn new(servers: Vec<String>) -> Result<Self, KafkaClusterError> {
        if servers.is_empty()
            || servers
                .iter()
                .any(|server| server.split(',').any(|part| part.trim().is_empty()))
        {
            return Err(KafkaClusterError::MissingServer);
        }
        Ok(Self(Cluster::Brokers(servers.into())))
    }

    /// Use the in-process Kafka cluster for a memory client.
    #[must_use]
    pub const fn mock() -> Self {
        Self(Cluster::Mock)
    }

    /// Select the cluster once from `PROSODY_BOOTSTRAP_SERVERS` or
    /// `PROSODY_MOCK`.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid settings or a mock with live servers.
    pub fn from_env() -> Result<Self, KafkaClusterError> {
        let mock = from_env_with_fallback("PROSODY_MOCK", false)
            .map_err(KafkaClusterError::Environment)?;
        let servers = from_optional_vec_env("PROSODY_BOOTSTRAP_SERVERS")
            .map_err(KafkaClusterError::Environment)?;
        Self::resolve(mock, servers)
    }

    pub(super) fn resolve(
        mock: bool,
        servers: Option<Vec<String>>,
    ) -> Result<Self, KafkaClusterError> {
        match (mock, servers) {
            (true, None) => Ok(Self::mock()),
            (true, Some(_)) => Err(KafkaClusterError::ConflictingServers),
            (false, Some(servers)) => Self::new(servers),
            (false, None) => Err(KafkaClusterError::MissingServer),
        }
    }

    /// Whether the client uses the in-process cluster.
    #[must_use]
    pub const fn is_mock(&self) -> bool {
        matches!(self.0, Cluster::Mock)
    }

    /// Check the storage choice before the first Cassandra operation.
    pub(crate) fn require_live(&self) -> Result<(), KafkaClusterError> {
        match self.0 {
            Cluster::Brokers(_) => Ok(()),
            Cluster::Mock => Err(KafkaClusterError::MockWithCassandra),
        }
    }

    /// The servers that every Kafka component of this client uses.
    #[must_use]
    pub fn bootstrap_servers(&self) -> &[String] {
        match &self.0 {
            Cluster::Brokers(servers) => servers,
            Cluster::Mock => slice::from_ref(&MOCK_CLUSTER.bootstrap),
        }
    }
}

/// The client cannot select one Kafka cluster.
#[derive(Clone, Debug, Error)]
pub enum KafkaClusterError {
    /// A live cluster requires at least one server.
    #[error("specify at least one Kafka bootstrap server and omit empty entries")]
    MissingServer,
    /// The mock has its own servers.
    #[error("remove PROSODY_BOOTSTRAP_SERVERS when PROSODY_MOCK is true")]
    ConflictingServers,
    /// A live client cannot use mock Kafka.
    #[error("a Cassandra client requires a live Kafka cluster")]
    MockWithCassandra,
    /// An environment value could not be parsed.
    #[error("invalid Kafka configuration: {0}")]
    Environment(String),
}
