//! The differential proof that the Cassandra decision store is identical to
//! the memory store.

use super::suite::{Trace, keys, run_trace};
use crate::cassandra::errors::CassandraStoreError;
use crate::cassandra::{CassandraStore, TABLE_PENDING_SENDS};
use crate::decision::SegmentKey;
use crate::decision::limits::Limits;
use crate::decision::store::{
    CassandraDecisionStore, DecisionStore, DecisionWriter, MemoryDecisionStore, OpenError, Stored,
};
use crate::error::{ClassifyError, ErrorCategory};
use crate::test_util::{
    TEST_KEYSPACE, TEST_RUNTIME, integration_test_count, test_cassandra_config,
    test_cassandra_store,
};
use crate::tracing::init_test_logging;
use bytes::Bytes;
use color_eyre::Result;
use color_eyre::eyre::{bail, ensure};
use quickcheck::{QuickCheck, TestResult};
use thiserror::Error;
use tokio::join;
use uuid::Uuid;

/// The memory store and the Cassandra store, written together. A read fails
/// when their rows differ.
#[derive(Clone, Debug)]
struct Twin {
    memory: MemoryDecisionStore,
    cassandra: CassandraDecisionStore,
}

/// The stores disagree, or Cassandra fails.
#[derive(Debug, Error)]
enum TwinError {
    #[error("the memory row {memory:?} differs from the Cassandra row {cassandra:?}")]
    Diverged { memory: Stored, cassandra: Stored },
    #[error(transparent)]
    Cassandra(#[from] CassandraStoreError),
}

impl DecisionStore for Twin {
    type Error = TwinError;

    async fn read(&self, key: SegmentKey) -> Result<Stored, Self::Error> {
        let (Ok(memory), cassandra) = join!(self.memory.read(key), self.cassandra.read(key));
        let cassandra = cassandra?;
        if memory != cassandra {
            return Err(TwinError::Diverged { memory, cassandra });
        }
        Ok(cassandra)
    }

    async fn write(&self, key: SegmentKey, pending: Bytes) -> Result<(), Self::Error> {
        self.cassandra.write(key, pending.clone()).await?;
        let Ok(()) = self.memory.write(key, pending).await;
        Ok(())
    }
}

impl ClassifyError for TwinError {
    /// A divergence ends the trace, because a retry cannot hide it.
    fn classify_error(&self) -> ErrorCategory {
        match self {
            Self::Diverged { .. } => ErrorCategory::Terminal,
            Self::Cassandra(error) => error.classify_error(),
        }
    }
}

/// The same generated traces run against both stores, and each read compares
/// their rows. The final reads use a new Cassandra session, as a process
/// restart does, and the same memory store. At the end, each `pending_sends`
/// row holds the bytes of the memory row and uses the base TTL. Retry delays run in
/// real time.
#[test]
fn prop_cassandra_matches_memory() {
    fn prop(trace: Trace) -> TestResult {
        match TEST_RUNTIME.block_on(differential(trace)) {
            Ok(()) => TestResult::passed(),
            Err(error) => TestResult::error(format!("{error:?}")),
        }
    }
    init_test_logging();
    QuickCheck::new()
        .tests(integration_test_count(25))
        .quickcheck(prop as fn(Trace) -> TestResult);
}

async fn differential(trace: Trace) -> Result<()> {
    let memory = MemoryDecisionStore::default();
    let shared = test_cassandra_store().await?.clone();
    let store = Twin {
        memory: memory.clone(),
        cassandra: CassandraDecisionStore::new(shared.clone(), TEST_KEYSPACE).await?,
    };
    let process = CassandraStore::new(&test_cassandra_config()).await?;
    let restarted = Twin {
        memory: memory.clone(),
        cassandra: CassandraDecisionStore::new(process, TEST_KEYSPACE).await?,
    };
    let keys = keys();
    run_trace(store, restarted, keys, trace).await?;

    let select = format!(
        "SELECT recovery_data, TTL(recovery_data) FROM {TEST_KEYSPACE}.{TABLE_PENDING_SENDS} \
         WHERE segment_id = ?"
    );
    for key in keys {
        let row = shared
            .session()
            .query_unpaged(select.as_str(), (key,))
            .await?
            .into_rows_result()?
            .maybe_first_row::<(Option<Vec<u8>>, Option<i32>)>()?;
        match (memory.read(key).await?, row) {
            (Stored::Missing, None) => {}
            (Stored::Value(bytes), Some((Some(data), Some(ttl)))) => {
                ensure!(bytes == data, "the bytes differ for {key:?}");
                ensure!(
                    (1_i32..=i32::from(shared.base_ttl())).contains(&ttl),
                    "unexpected TTL {ttl}"
                );
            }
            rows => bail!("unexpected rows for {key:?}: {rows:?}"),
        }
    }
    Ok(())
}

/// A null value must stop recovery and leave the row unchanged.
#[test]
fn null_row_does_not_open() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        let shared = test_cassandra_store().await?.clone();
        let store = CassandraDecisionStore::new(shared.clone(), TEST_KEYSPACE).await?;
        let [key, _] = keys();
        let table = format!("{TEST_KEYSPACE}.{TABLE_PENDING_SENDS}");
        shared
            .session()
            .query_unpaged(
                format!("INSERT INTO {table} (segment_id) VALUES (?)"),
                (key,),
            )
            .await?;

        let opened = DecisionWriter::open(store.clone(), key, Limits::DEFAULT).await;
        ensure!(
            matches!(opened, Err(OpenError::Null)),
            "a null row opened as {opened:?}"
        );
        let row = shared
            .session()
            .query_unpaged(
                format!("SELECT segment_id, recovery_data FROM {table} WHERE segment_id = ?"),
                (key,),
            )
            .await?
            .into_rows_result()?
            .maybe_first_row::<(Uuid, Option<Vec<u8>>)>()?;
        ensure!(row == Some((key.0, None)), "the null row reads {row:?}");
        Ok(())
    })
}
