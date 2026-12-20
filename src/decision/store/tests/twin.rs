//! The differential proof that the Cassandra decision store is identical to
//! the memory store.

use super::suite::{Trace, keys, run_trace};
use crate::cassandra::errors::CassandraStoreError;
use crate::cassandra::{CassandraStore, TABLE_DEDUPLICATION};
use crate::decision::SegmentKey;
use crate::decision::store::{CassandraDecisionStore, DecisionStore, MemoryDecisionStore};
use crate::error::{ClassifyError, ErrorCategory};
use crate::test_util::{
    TEST_KEYSPACE, TEST_RUNTIME, integration_test_count, test_cassandra_config,
    test_cassandra_store,
};
use crate::tracing::init_test_logging;
use bytes::Bytes;
use color_eyre::Result;
use color_eyre::eyre::ensure;
use quickcheck::{QuickCheck, TestResult};
use thiserror::Error;
use tokio::join;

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
    Diverged {
        memory: Option<Bytes>,
        cassandra: Option<Bytes>,
    },
    #[error(transparent)]
    Cassandra(#[from] CassandraStoreError),
}

impl DecisionStore for Twin {
    type Error = TwinError;

    async fn read(&self, key: SegmentKey) -> Result<Option<Bytes>, Self::Error> {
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
/// restart does, and the same memory store. Each segment row that the store
/// wrote has no TTL. Retry delays run in real time.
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
        memory,
        cassandra: CassandraDecisionStore::new(process, TEST_KEYSPACE).await?,
    };
    let keys = keys();
    run_trace(store, restarted, keys, trace).await?;

    let ttl =
        format!("SELECT TTL(pending) FROM {TEST_KEYSPACE}.{TABLE_DEDUPLICATION} WHERE id = ?");
    for key in keys {
        let row = shared
            .session()
            .query_unpaged(ttl.as_str(), (key,))
            .await?
            .into_rows_result()?
            .maybe_first_row::<(Option<i32>,)>()?;
        ensure!(
            matches!(row, None | Some((None,))),
            "segment {key:?} has TTL {row:?}"
        );
    }
    Ok(())
}
