//! A remote point read must respect a clear even when fallback holds the old
//! value.
use super::*;
use crate::consumer::KeyedStateConfiguration;
use crate::consumer::middleware::deduplication::MemoryDeduplicationStore;
use crate::consumer::partition::Assignment;
use crate::consumer::partition::dispatch::Services;
use crate::error::ClassifyError;
use crate::peer::router::PeerId;
use crate::peer::router::directory::tests::{
    suite::STABLE_LEASE,
    support::{cassandra_directory, registration},
};
use crate::peer::router::directory::{DirectAddress, PeerDirectory};
use crate::peer::router::grpc::state::Owner;
use crate::peer::{GrpcRouter, OwnerQuery, PeerConfiguration, Router};
use crate::state::cached::Cached;
use crate::state::cell::Values;
use crate::state::fjall::{CacheRead, FjallCellCache, test_db};
use crate::state::manager::{Admission, PartitionStateManager, test_manager};
use crate::state::tests::cell_suite::value_cell;
use crate::state::{CollectionId, StateVisibility};
use crate::state::{StateAccessError, StateKey};
use crate::state_reader::FallbackPolicy;
use crate::state_reader::tests::support::registry_of;
use crate::timers::test_support::setup_timer_manager;
use bytes::Bytes;
use futures::FutureExt;
use serde_json::from_slice;
use std::net::SocketAddr;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio::task::yield_now;
use tokio::time::timeout;
use tokio::try_join;
use tonic::Code;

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

fn install(
    backend: &CassandraReaderBackend,
    assignment: &Assignment,
    registry: &Arc<CollectionDefRegistry>,
    key: &StateKey,
    cache: &FjallCellCache,
) -> (
    Cached<CassandraCellStore>,
    impl PartitionStateManager + use<>,
) {
    let cell = Owner::install(assignment, key.segment_id, &backend.cells, registry, || {
        Cached::new(cache.clone(), backend.owner_cell())
    });
    let manager = test_manager(
        cell.clone(),
        MemoryDeduplicationStore::new(),
        registry.clone(),
        key.segment_id,
        cell.checks(),
        (),
    );
    (cell, manager)
}

async fn commit(
    cell: &Cached<CassandraCellStore>,
    registry: &Arc<CollectionDefRegistry>,
    key: &StateKey,
    event: u128,
    value: Option<Value>,
) -> Result<()> {
    owner_commit_cell(
        cell.clone(),
        registry,
        key,
        value_state::<JsonCodec>(VALUE_NAME),
        event,
        |handle| async move {
            match value {
                Some(payload) => handle.set(payload).await?,
                None => handle.clear().await?,
            }
            Ok(())
        },
    )
    .await
}

async fn query_router(
    backend: &CassandraReaderBackend,
) -> Result<(GrpcRouter, mpsc::Receiver<OwnerQuery>)> {
    let (queries, inbox) = mpsc::channel(1);
    let config = PeerConfiguration::builder()
        .queries(queries)
        .bind_address("127.0.0.1:0".parse::<SocketAddr>()?)
        .build()?;
    let router = GrpcRouter::with_owners(
        &config,
        backend.cells.session.clone(),
        backend.cells.owners.clone(),
    )
    .await?;
    Ok((router, inbox))
}

async fn start_owner(
    backend: &CassandraReaderBackend,
    deps: &Deps,
    id: &CollectionId,
    assignment: &Assignment,
) -> Result<()> {
    let stale = silent_owner(backend, deps, id).await?;
    assignment.serve_reads();
    timeout(Duration::from_secs(10), async {
        while backend
            .cells
            .owner(id.state_key().segment_id)
            .await?
            .is_none_or(|(_, token)| token == stale)
        {
            yield_now().await;
        }
        Ok(())
    })
    .await?
}

async fn receive(inbox: &mut mpsc::Receiver<OwnerQuery>) -> Result<OwnerQuery> {
    timeout(Duration::from_secs(2), inbox.recv())
        .await?
        .ok_or_else(|| eyre!("missing query"))
}

async fn revoke(inbox: &mut mpsc::Receiver<OwnerQuery>, assignment: &Assignment) -> Result<()> {
    let query = receive(inbox).await?;
    assignment.finish().await;
    ensure!(
        query
            .get(value_state::<JsonCodec>(VALUE_NAME), &())
            .await
            .is_err()
    );
    query.respond(Bytes::new());
    Ok(())
}

fn published_registry() -> Result<Arc<CollectionDefRegistry>> {
    let mut registry = CollectionDefRegistry::default();
    let mut def = CollectionDef::new(None);
    def.visibility = StateVisibility::Published;
    registry.register(&value_state::<JsonCodec>(VALUE_NAME), def)?;
    registry.register(&map_state::<I64KeyCodec, JsonCodec>(MAP_NAME), def)?;
    registry.register(&set_state::<I64KeyCodec>(SET_NAME), def)?;
    Ok(Arc::new(registry))
}

async fn keyed_queries(
    backend: &CassandraReaderBackend,
    deps: &Deps,
    key: &StateKey,
    inbox: &mut mpsc::Receiver<OwnerQuery>,
) -> Result<()> {
    let map = map_state::<I64KeyCodec, JsonCodec>(MAP_NAME);
    let set = set_state::<I64KeyCodec>(SET_NAME);
    owner_commit_cell(
        backend.owner_cell(),
        &backend.registry(),
        key,
        map,
        4,
        |handle| async move {
            handle.set(&-7, Value::from(42_i32)).await?;
            Ok(())
        },
    )
    .await?;
    owner_commit_cell(
        backend.owner_cell(),
        &backend.registry(),
        key,
        set,
        5,
        |handle| async move {
            handle.insert(&-7).await?;
            Ok(())
        },
    )
    .await?;
    let routes = deps
        .routes
        .as_ref()
        .ok_or_else(|| eyre!("missing routes"))?;
    // The payload alone fits. The complete request exceeds the wire limit.
    let target = CollectionId::new(key.clone(), StateType::Application, state_name(MAP_NAME)?);
    let payload = Bytes::from(vec![0; 4 * 1024 * 1024]);
    assert_eq!(routes.query(&target, payload).await, Err(Code::OutOfRange));

    for name in [MAP_NAME, SET_NAME] {
        let id = CollectionId::new(key.clone(), StateType::Application, state_name(name)?);
        let handler = async {
            let query = receive(inbox).await?;
            let wrong = query.get(value_state::<JsonCodec>(name), &()).await;
            ensure!(matches!(
                wrong,
                Err(StateAccessError::IdentityMismatch { .. })
            ));
            if name == MAP_NAME {
                let (hit, miss) = try_join!(query.get(map, &-7), query.get(map, &7))?;
                ensure!(hit.as_deref() == Some(&b"42"[..]) && miss.is_none());
            } else {
                let (hit, miss) = try_join!(query.get(set, &-7), query.get(set, &7))?;
                ensure!(hit.is_some() && miss.is_none());
            }
            query.respond(Bytes::new());
            Ok::<_, color_eyre::Report>(())
        };
        let (answer, outcome) = tokio::join!(routes.query(&id, Bytes::new()), handler);
        outcome?;
        ensure!(answer == Ok(Bytes::new()));
    }
    Ok(())
}

async fn answer_length(inbox: &mut mpsc::Receiver<OwnerQuery>, key: &str) -> Result<()> {
    let query = receive(inbox).await?;
    ensure!(query.target() == (key, VALUE_NAME));
    ensure!(query.request == "length");
    let value = query.get(value_state::<JsonCodec>(VALUE_NAME), &()).await?;
    query.respond(value.map_or(0, |v| v.len()).to_string().into());
    Ok(())
}

/// A silent peer must not prevent the next read from finding its successor.
async fn silent_owner(
    backend: &CassandraReaderBackend,
    deps: &Deps,
    id: &CollectionId,
) -> Result<Uuid> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let mut peer = registration(PeerId::from_bytes(Uuid::new_v4().into_bytes()));
    peer.direct = DirectAddress::new(listener.local_addr()?)?;
    peer.network = None;
    let directory = cassandra_directory(STABLE_LEASE).await?;
    directory.register(&peer).await?;
    let token = Uuid::new_v4();
    backend
        .cells
        .advertise(id.state_key().segment_id, &peer.peer.to_string(), token)
        .await?;
    assert_failure(deps, id, Code::DeadlineExceeded).await?;
    directory.deregister(&peer).await?;
    Ok(token)
}

async fn check_retired(deps: &Deps, key: &StateKey) -> Result<()> {
    let retired = CollectionId::new(key.clone(), StateType::Application, state_name("retired")?);
    assert_failure(deps, &retired, Code::PermissionDenied).await
}

async fn assert_failure(deps: &Deps, id: &CollectionId, code: Code) -> Result<()> {
    let result = deps
        .routes
        .as_ref()
        .ok_or_else(|| eyre!("missing routes"))?
        .read::<Values>(id, value_cell().as_ref(), FallbackPolicy::OwnerOnly)
        .await;
    ensure!(result == Err(code), "expected {code:?}, got {result:?}");
    Ok(())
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
        ensure!(standalone.get(key.clone()).await? == Some(Value::from("old")));

        let cache = test_db::cache("remote_read")?;
        let registry = published_registry()?;
        let (_stream, timers, assignment) = setup_timer_manager().await?;
        let (cell, manager) = install(backend, &assignment, &registry, &state_key, &cache);
        let services = Services {
            timer_manager: &timers,
            state_manager: &manager,
            assignment: &assignment,
        };
        let (router, mut inbox) = query_router(backend).await?;
        let owner = assignment
            .reads
            .get()
            .ok_or_else(|| eyre!("missing assignment owner"))?;
        let id = CollectionId::new(state_key.clone(), StateType::Application, name);
        let outcome: Result<()> = async {
            start_owner(backend, &deps, &id, &assignment).await?;
            let (rejected, handled) =
                tokio::join!(strict.query(key.clone(), Bytes::new()), async {
                    receive(&mut inbox).await.map(drop)
                });
            handled?;
            ensure!(rejected.is_err_and(|error| error.is_recoverable()));
            keyed_queries(backend, &deps, &state_key, &mut inbox).await?;
            let mut search = async || -> Result<Bytes> {
                let request = strict.query(key.clone(), Bytes::from_static(b"length"));
                let (answer, handled) = tokio::join!(request, answer_length(&mut inbox, &key));
                handled?;
                Ok(answer?)
            };
            let busy = owner.stripe(&key).read().await;
            assert_eq!(search().await?, "5");
            drop(busy);
            ensure!(matches!(
                cache.get::<Values>(&id, value_cell().as_ref()).await?,
                CacheRead::Miss
            ));
            assert_eq!(search().await?, "5");
            ensure!(matches!(
                cache.get::<Values>(&id, value_cell().as_ref()).await?,
                CacheRead::Hit(_)
            ));
            ensure!(strict.get(key.clone()).await? == Some(Value::from("old")));

            check_retired(&deps, &state_key).await?;
            let (dispatch, admission) = services.admit(key.clone()).await;
            ensure!(matches!(admission, Admission::Fresh));
            ensure!(owner.stripe(&key).try_write().is_err());
            assert_eq!(search().await?, "5");
            let (first, second) = try_join!(strict.get(key.clone()), strict.get(key.clone()))?;
            ensure!(first == Some(Value::from("old")) && second == first);
            let independent = format!("{key}-absent");
            ensure!(strict.get(independent).await?.is_none());

            commit(&cell, &registry, &state_key, 2, None).await?;
            drop(dispatch);
            assert_eq!(search().await?, "0");
            ensure!(standalone.get(key.clone()).await? == Some(Value::from("old")));
            ensure!(reader.get(key.clone()).await?.is_none());
            ensure!(!strict.contains(key.clone()).await?);
            let large = Value::from("x".repeat(4 * 1024 * 1024 + 1));
            let (dispatch, _) = services.admit(key.clone()).await;
            commit(&cell, &registry, &state_key, 3, Some(large.clone())).await?;
            drop(dispatch);
            ensure!(strict.get(key.clone()).await? == Some(large));
            let (answer, done) = tokio::join!(
                strict.query(key.clone(), Bytes::new()),
                revoke(&mut inbox, &assignment)
            );
            done?;
            ensure!(answer.is_err());
            Ok(())
        }
        .await;
        assignment.finish().await;
        let after = strict.get(key.clone()).await;
        let fallback = reader.get(key).await;
        router.shutdown().await?;
        outcome?;
        ensure!(after.is_err());
        ensure!(fallback? == Some(Value::from("old")));
        Ok(())
    })
}

/// A miss under dispatch must never populate the cache. A fresh assignment
/// must observe the last commit even if the caller dropped a read.
#[test]
fn owner_fills_follow_commits() {
    fn property(trace: &Trace<Option<u8>>) -> Result<bool> {
        TEST_RUNTIME.block_on(async {
            let backend = cassandra_backend().await?;
            let (_, state_key) = seed(backend).await?;
            let descriptor = value_state::<JsonCodec>(VALUE_NAME);
            let id = CollectionId::new(
                state_key.clone(),
                StateType::Application,
                state_name(VALUE_NAME)?,
            );
            let key = &state_key.key;
            let mut expected = Some(Value::from("old"));
            let mut event = 1_u128;
            let mut def = CollectionDef::new(None);
            def.visibility = StateVisibility::Published;
            let registry = registry_of(&descriptor, def)?;
            let point = value_cell();
            for operations in trace.events_ops().chain([&[][..]]) {
                let (_stream, timers, assignment) = setup_timer_manager().await?;
                let cache = test_db::cold_cache("owner_model")?;
                let (cell, manager) = install(backend, &assignment, &registry, &state_key, &cache);
                let owner = assignment
                    .reads
                    .get()
                    .ok_or_else(|| eyre!("missing owner"))?;
                let stripe = owner.stripe(key);
                let services = Services {
                    timer_manager: &timers,
                    state_manager: &manager,
                    assignment: &assignment,
                };
                let read = || {
                    backend.cells.peer_read::<Values, _, _>(
                        &cell,
                        || stripe.try_write(),
                        &id,
                        point.as_ref(),
                    )
                };
                let (dispatch, _) = services.admit(key.clone()).await;
                let busy = read().await?;
                if !matches!(
                    cache.get::<Values>(&id, point.as_ref()).await?,
                    CacheRead::Miss
                ) {
                    return Ok(false);
                }
                drop(dispatch);
                if let Some(answer) = read().now_or_never() {
                    answer?;
                }
                let fresh = read().await?;
                if fresh != busy
                    || fresh.as_deref().map(from_slice::<Value>).transpose()? != expected
                {
                    return Ok(false);
                }
                for op in operations {
                    event += 1;
                    let (dispatch, _) = services.admit(key.clone()).await;
                    commit(&cell, &registry, &state_key, event, op.map(Value::from)).await?;
                    drop(dispatch);
                    expected = op.map(Value::from);
                    if read()
                        .await?
                        .as_deref()
                        .map(from_slice::<Value>)
                        .transpose()?
                        != expected
                    {
                        return Ok(false);
                    }
                }
                assignment.finish().await;
            }
            Ok(true)
        })
    }
    QuickCheck::new()
        .tests(integration_test_count(5))
        .quickcheck(ModelProperty(|trace| property(&trace)));
}
