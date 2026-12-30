//! A remote point read must respect a clear even when fallback holds the old
//! value.
use super::*;
use crate::consumer::KeyedStateConfiguration;
use crate::consumer::partition::Assignment;
use crate::peer::router::grpc::state::Owner;
use crate::peer::{GrpcRouter, PeerConfiguration, Router};
use crate::state::StateKey;
use crate::state::cached::Cached;
use crate::state::cell::Values;
use crate::state::fjall::{CacheRead, CacheSlot, test_db};
use crate::state::tests::cell_suite::value_cell;
use crate::state::{CollectionId, StateVisibility};
use crate::state_reader::FallbackPolicy;
use crate::state_reader::tests::support::registry_of;
use std::array;
use std::net::SocketAddr;
use std::ptr;
use std::time::Duration;
use tokio::sync::Notify;
use tokio::sync::RwLock;
use tokio::time::timeout;

type Deps = StateReaderDependencies<JsonCodec, CoreCassandraReaderBackend<JsonCodec, ()>>;

async fn seed(backend: &CassandraReaderBackend) -> Result<(SubsystemName, StateKey)> {
    let (sub, group, key) = namespace()?;
    let descriptor = value_state::<JsonCodec>(VALUE_NAME);
    let name = state_name(VALUE_NAME)?;
    let count = PartitionCount::MIN;
    let topic = reader_topic();
    let state_key = source_state_key(topic, &group, &key, count)?;
    let identity = DurableDescriptorIdentity::from_identity(
        descriptor.state_type(),
        name.as_str(),
        &descriptor.structural_identity(),
    );
    backend
        .publish(&sub, &name, &group, topic, count, &identity)
        .await?;
    owner_commit_cell(
        backend.owner_cell(),
        &backend.registry(),
        &state_key,
        descriptor,
        1,
        |handle| async move {
            handle.set(Value::from("old")).await?;
            Ok(())
        },
    )
    .await?;

    Ok((sub, state_key))
}

#[test]
fn remote_point_fallback() -> Result<()> {
    TEST_RUNTIME.block_on(async {
        let backend = cassandra_backend().await?;
        let (sub, state_key) = seed(backend).await?;
        let key = state_key.key.clone();
        let descriptor = value_state::<JsonCodec>(VALUE_NAME);
        let name = state_name(VALUE_NAME)?;
        let config = KeyedStateConfiguration::builder()
            .read_cache_ttl(Some(Duration::from_secs(300)))
            .build()?;
        let deps = Deps::cassandra(&test_cassandra_config(), &config).await?;
        let reader = StateReader::new(&deps, sub, descriptor)?;
        let strict = reader
            .clone()
            .with_fallback_policy(FallbackPolicy::OwnerOnly);
        let standalone = reader
            .clone()
            .with_fallback_policy(FallbackPolicy::Standalone);
        ensure!(reader.get(key.clone()).await? == Some(Value::from("old")));
        ensure!(strict.get(key.clone()).await.is_err());

        let cache = test_db::cache("remote_read")?;
        let slot = CacheSlot::from(cache.clone());
        let cell = Cached::new(slot, backend.owner_cell());
        let mut def = CollectionDef::new(None);
        def.visibility = StateVisibility::Published;
        let registry = registry_of(&descriptor, def)?;
        let assignment = Assignment::default();
        let owner = Arc::new(Owner {
            phase: assignment.subscribe(),
            hash: ahash::RandomState::new(),
            stripes: array::from_fn(|_| RwLock::new(())),
            ready: Notify::new(),
            segment: state_key.segment_id,
            resources: backend.cells.clone(),
            cell: cell.clone(),
            registry: registry.clone(),
        });
        let config = PeerConfiguration::builder()
            .bind_address("127.0.0.1:0".parse::<SocketAddr>()?)
            .build()?;
        let router = GrpcRouter::new(&config, backend.cells.session.clone()).await?;
        let task = tokio::spawn(owner.clone().serve());
        let outcome: Result<()> = async {
            timeout(Duration::from_secs(10), owner.ready.notified()).await?;
            ensure!(strict.get(key.clone()).await? == Some(Value::from("old")));
            let id = CollectionId::new(state_key.clone(), StateType::Application, name);
            ensure!(matches!(
                cache.get::<Values>(&id, value_cell().as_ref()).await?,
                CacheRead::Hit(_)
            ));
            let dispatch = owner.stripe(&key).read().await;
            ensure!(strict.get(key.clone()).await.is_err());
            let independent = (0_u8..128)
                .map(|index| format!("other-{index}"))
                .find(|other| !ptr::eq(owner.stripe(&key), owner.stripe(other)))
                .ok_or_else(|| eyre!("no independent stripe"))?;
            ensure!(strict.get(independent).await?.is_none());

            owner_commit_cell(
                cell,
                &registry,
                &state_key,
                descriptor,
                2,
                |handle| async move {
                    handle.clear().await?;
                    Ok(())
                },
            )
            .await?;
            drop(dispatch);
            ensure!(standalone.get(key.clone()).await? == Some(Value::from("old")));
            ensure!(reader.get(key.clone()).await?.is_none());
            ensure!(!strict.contains(key.clone()).await?);
            Ok(())
        }
        .await;
        assignment.finish().await;
        task.await?;
        let after = strict.get(key.clone()).await;
        let fallback = reader.get(key).await;
        router.shutdown().await?;
        outcome?;
        ensure!(after.is_err());
        ensure!(fallback? == Some(Value::from("old")));
        Ok(())
    })
}
