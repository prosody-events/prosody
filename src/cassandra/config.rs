//! Configuration for Cassandra connectivity.

use crate::cassandra::validate_ttl;
use crate::util::{
    from_duration_env_with_fallback, from_env_with_fallback, from_option_env,
    from_option_env_or_file, from_vec_env,
};
use derive_builder::Builder;
use educe::Educe;
use std::time::Duration;
use validator::{Validate, ValidationError};

/// Configuration for Cassandra connectivity across all Prosody components.
#[derive(Builder, Clone, Educe, Validate)]
#[educe(Debug)]
#[validate(schema(function = "validate_rack"))]
pub struct CassandraConfiguration {
    /// List of Cassandra contact nodes (hostnames or IPs).
    ///
    /// Environment variable: `PROSODY_CASSANDRA_NODES`
    /// Default: None (must be specified)
    ///
    /// At least one Cassandra node must be provided to establish an initial
    /// connection with the cluster. Multiple nodes improve failover behavior.
    #[builder(default = "from_vec_env(\"PROSODY_CASSANDRA_NODES\")?", setter(into))]
    #[validate(length(min = 1_u64))]
    pub nodes: Vec<String>,

    /// Keyspace to use for storing all Prosody data.
    ///
    /// Environment variable: `PROSODY_CASSANDRA_KEYSPACE`
    /// Default: `"prosody"`
    #[builder(
        default = "from_env_with_fallback(\"PROSODY_CASSANDRA_KEYSPACE\", \"prosody\".to_owned())?",
        setter(into)
    )]
    #[validate(length(min = 1_u64))]
    pub keyspace: String,

    /// Preferred datacenter for query routing.
    ///
    /// Environment variable: `PROSODY_CASSANDRA_DATACENTER`
    /// Default: None
    #[builder(
        default = "from_option_env(\"PROSODY_CASSANDRA_DATACENTER\")?",
        setter(into)
    )]
    pub datacenter: Option<String>,

    /// Preferred rack identifier for topology-aware routing.
    ///
    /// Environment variable: `PROSODY_CASSANDRA_RACK`, or
    /// `PROSODY_CASSANDRA_RACK_FILE` to name a file that holds the value
    /// Default: None
    ///
    /// The rack applies only together with `datacenter`, so a rack without a
    /// datacenter fails at startup. When no node in the datacenter is in the
    /// rack, queries go to any node in the datacenter.
    #[builder(
        default = "from_option_env_or_file(\"PROSODY_CASSANDRA_RACK\")?",
        setter(into)
    )]
    pub rack: Option<String>,

    /// Username for authenticating with Cassandra.
    ///
    /// Environment variable: `PROSODY_CASSANDRA_USER`
    /// Default: None
    #[builder(default = "from_option_env(\"PROSODY_CASSANDRA_USER\")?", setter(into))]
    pub user: Option<String>,

    /// Password for authenticating with Cassandra.
    ///
    /// Environment variable: `PROSODY_CASSANDRA_PASSWORD`
    /// Default: None
    #[builder(
        default = "from_option_env(\"PROSODY_CASSANDRA_PASSWORD\")?",
        setter(into)
    )]
    #[educe(Debug(ignore))]
    pub password: Option<String>,

    /// Retention period for data in Cassandra.
    ///
    /// Prosody adds retention to the target time of scheduled work.
    /// For pending sends, retention starts at each write. Allow enough time
    /// for recovery. After expiry, an incomplete batch can lose outputs or
    /// leave some state changes incomplete.
    ///
    /// Environment variable: `PROSODY_CASSANDRA_RETENTION`
    /// Default: 1 year
    /// Range: 1 minute to ~20 years (Cassandra's TTL limit of 630,720,000
    /// seconds)
    #[builder(
        default = "from_duration_env_with_fallback(\"PROSODY_CASSANDRA_RETENTION\", \
                   Duration::from_hours(365 * 24))?",
        setter(into)
    )]
    #[validate(custom(function = "validate_ttl"))]
    pub retention: Duration,
}

impl CassandraConfigurationBuilder {
    pub(crate) fn has_nodes(&self) -> bool {
        self.nodes.is_some()
    }
}

impl CassandraConfiguration {
    /// Creates a new configuration builder.
    #[must_use]
    pub fn builder() -> CassandraConfigurationBuilder {
        CassandraConfigurationBuilder::default()
    }
}

/// Rejects a rack without a datacenter. The rack selects nodes inside the
/// preferred datacenter, so it has no meaning alone.
fn validate_rack(config: &CassandraConfiguration) -> Result<(), ValidationError> {
    let (Some(rack), None) = (&config.rack, &config.datacenter) else {
        return Ok(());
    };
    Err(
        ValidationError::new("rack_without_datacenter").with_message(
            format!(
                "PROSODY_CASSANDRA_RACK is {rack}, but PROSODY_CASSANDRA_DATACENTER is not set, \
                 so Prosody cannot start. The rack chooses nodes inside the datacenter. Set \
                 PROSODY_CASSANDRA_DATACENTER, or remove PROSODY_CASSANDRA_RACK."
            )
            .into(),
        ),
    )
}
