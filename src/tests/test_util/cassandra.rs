//! Cassandra fixtures for unit tests.

use crate::cassandra::{CassandraConfiguration, CassandraStore};
use color_eyre::Result;
use std::time::Duration;
use tokio::sync::OnceCell;

/// The shared, pre-migrated keyspace every Cassandra-backed test runs against.
///
/// Tests never create per-test keyspaces — minting one per test leaks schema
/// (orphaned keyspaces bloat the cluster and eventually time out migration
/// tests). Isolation comes from fresh per-test identifiers (segment ids,
/// group ids, topics) instead.
pub const TEST_KEYSPACE: &str = "prosody_test";

/// One store per test process. `CassandraStore::new` runs the migrator, so a
/// store per property iteration would spend the run on schema checks.
static STORE: OnceCell<CassandraStore> = OnceCell::const_new();

/// Configuration for the local test cluster (`localhost:9042`) over the
/// shared, pre-migrated [`TEST_KEYSPACE`].
pub(crate) fn test_cassandra_config() -> CassandraConfiguration {
    CassandraConfiguration {
        datacenter: None,
        rack: None,
        nodes: vec!["localhost:9042".to_owned()],
        keyspace: TEST_KEYSPACE.to_owned(),
        user: None,
        password: None,
        retention: Duration::from_mins(10),
    }
}

/// The shared store over [`test_cassandra_config`], built once for the whole
/// test process.
pub(crate) async fn test_cassandra_store() -> Result<&'static CassandraStore> {
    STORE
        .get_or_try_init(|| async { CassandraStore::new(&test_cassandra_config()).await })
        .await
        .map_err(Into::into)
}
