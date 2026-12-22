use super::*;
use crate::cassandra::CassandraConfiguration;
use crate::test_util::TEST_KEYSPACE;
use std::time::Duration;

crate::dedup_store_tests!(async {
    let config = CassandraConfiguration::builder()
        .nodes(vec!["localhost:9042".to_owned()])
        .keyspace(TEST_KEYSPACE.to_owned())
        .build()
        .map_err(|e| color_eyre::eyre::eyre!("Config build failed: {e}"))?;

    let cassandra_store = CassandraStore::new(&config).await?;
    let queries =
        Arc::new(DeduplicationQueries::new(cassandra_store.session(), TEST_KEYSPACE).await?);

    Ok::<_, color_eyre::Report>(CassandraDeduplicationStore {
        store: cassandra_store,
        queries,
        ttl: Ttl::try_from(Duration::from_hours(1))?,
        cache: Arc::new(Cache::new(128)),
    })
});

/// Each segment retains exactly its last decision across replacement and clear.
#[test]
fn prop_transaction_row_matches_memory() -> color_eyre::Result<()> {
    use crate::consumer::middleware::deduplication::MemoryDeduplicationStore;
    use crate::test_util::{TEST_RUNTIME, integration_test_count, test_cassandra_store};
    use color_eyre::eyre::ensure;
    use quickcheck::{Arbitrary, Gen};
    TEST_RUNTIME.block_on(async {
        let store = test_cassandra_store().await?.clone();
        let queries = Arc::new(DeduplicationQueries::new(store.session(), TEST_KEYSPACE).await?);
        let provider =
            CassandraDeduplicationStoreProvider::new(store, queries, Ttl::MIN, NonZeroUsize::MIN);
        let disk = provider.create_store(Topic::from("input"), 0, "decisions");
        let memory = MemoryDeduplicationStore::new();
        let ids = [Uuid::new_v4(), Uuid::new_v4()];
        let mut model = [None, None];
        let mut rng = Gen::new(128);
        for _ in 0..integration_test_count(25) {
            let i = usize::from(bool::arbitrary(&mut rng));
            let value = Vec::<u8>::arbitrary(&mut rng);
            for bytes in [value.as_slice(), &[], value.as_slice()] {
                model[i] = Some(bytes.to_vec());
                disk.pending(ids[i], Some(bytes)).await?;
                memory.pending(ids[i], Some(bytes)).await?;
                for (index, id) in ids.iter().enumerate() {
                    let expected = model[index].as_deref();
                    ensure!(memory.pending(*id, None).await?.as_deref() == expected);
                    ensure!(disk.pending(*id, None).await?.as_deref() == expected);
                }
            }
        }
        Ok(())
    })
}
