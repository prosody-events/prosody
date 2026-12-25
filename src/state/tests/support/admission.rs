use super::*;
use crate::codec::JsonCodec;
use crate::consumer::partition::ShutdownPhase;
use crate::state::cell::Values;
use crate::state::descriptor::{DescriptorIdentity, value_state};
use crate::state::manager::{Admission, PartitionStateManager, test_manager};
use crate::state::registry::{CollectionDef, CollectionDefRegistry};
use crate::state::store::CellRead;
use crate::state::tests::support::listed;
use crate::timers::test_support::setup_timer_manager;
use std::slice::from_ref;

/// Runs the production admission path over the supplied registered collections.
pub(crate) async fn admit_registered<S: CellStore>(
    store: &S,
    dedup: &MemoryDeduplicationStore,
    collections: &[CollectionRef],
) -> Result<Admission> {
    let first = collections
        .first()
        .ok_or_else(|| color_eyre::eyre::eyre!("admission needs a collection"))?;
    let mut registry = CollectionDefRegistry::default();
    for collection in collections {
        let id = collection.id();
        registry.register_identity(
            id.state_type(),
            id.name().as_str(),
            value_state::<JsonCodec>(id.name().as_str()).structural_identity(),
            CollectionDef::new(collection.ttl()),
        )?;
    }
    let manager = test_manager(
        store.clone(),
        dedup.clone(),
        Arc::new(registry),
        first.id().state_key().segment_id,
        (),
        (),
    );
    let (_stream, timers, shutdown) = setup_timer_manager().await?;
    let admission = manager
        .admit(
            first.id().state_key().key.clone(),
            &timers,
            &shutdown.subscribe(),
        )
        .await;
    shutdown.send_replace(ShutdownPhase::Cancelling);
    Ok(admission)
}

pub(crate) async fn admit_collection<S: CellStore>(
    store: &S,
    dedup: &MemoryDeduplicationStore,
    collection: &CollectionRef,
) -> Result<bool> {
    Ok(admit_registered(store, dedup, from_ref(collection)).await? == Admission::Fresh)
}

/// Checks replay isolation and admission idempotence against the real manager.
pub(crate) async fn run_admit_soundness<S: CellStore>(
    store: S,
    dedup: MemoryDeduplicationStore,
    value: u8,
    committed: bool,
) -> Result<bool> {
    use crate::state::cell::{Committed, ProvisionalWrite};
    use crate::state::marker::EventMarker;
    use crate::state::tests::cell_suite::{bytes, value_cell};
    let key = StateKey::new(Uuid::new_v4(), Arc::from("admit"));
    let collections = collection_pair(&key)?;
    let touched: Arc<[_]> = collections
        .iter()
        .map(|c| (c.id().state_type(), c.id().name().clone()))
        .collect();
    let e = probe(1);
    let c = probe(2);
    let initial_evidence = evidence(touched.clone(), Some(Uuid::from_u128(1)));
    let cell = value_cell();
    // The first event commits both collections. Its evidence survives its dedup
    // window.
    for collection in &collections {
        let writes = [(
            cell.clone(),
            ProvisionalWrite::new(Some(bytes(value)), Committed::new(None), e),
        )];
        let marker = EventMarker::frozen(e, &writes, Vec::new(), &initial_evidence);
        store
            .write_provisional(collection, listed(&marker, &writes)?)
            .await?;
        store
            .commit_provisional(collection, &marker, &writes)
            .await?;
    }
    // Seed the dedup store after e expires, with only c retained.
    dedup.insert(Uuid::from_u128(2)).await?;
    let newer = bytes(value.wrapping_add(1));
    let writes = [(
        cell.clone(),
        ProvisionalWrite::new(Some(newer.clone()), Committed::new(Some(bytes(value))), c),
    )];
    let marker = EventMarker::frozen(
        c,
        &writes,
        Vec::new(),
        &evidence(touched.clone(), Some(Uuid::from_u128(2))),
    );
    store
        .write_provisional(&collections[0], listed(&marker, &writes)?)
        .await?;
    store
        .commit_provisional(&collections[0], &marker, &writes)
        .await?;

    let replay = bytes(value.wrapping_add(2));
    let writes = [(
        cell.clone(),
        ProvisionalWrite::new(Some(replay.clone()), Committed::new(Some(newer.clone())), e),
    )];
    let marker = EventMarker::frozen(
        e,
        &writes,
        Vec::new(),
        &evidence(touched.clone(), Some(Uuid::from_u128(1))),
    );
    store
        .write_provisional(&collections[0], listed(&marker, &writes)?)
        .await?;
    if committed {
        store
            .commit_provisional(&collections[0], &marker, &writes)
            .await?;
    }
    let counted = CountingCellStore::new(store.clone());
    ensure!(admit_registered(&counted, &dedup, &collections).await? == Admission::Fresh);
    // A batch that is not cleared can still need the evidence of its stage.
    let kept = store.marker_state(collections[0].id()).await?.committed;
    ensure!(
        kept.is_some_and(|kept| kept.event == if committed { e } else { c }),
        "a restore lost the evidence of an earlier stage"
    );
    let expected = if committed { replay } else { newer };
    ensure!(
        CellRead::<Values>::read(&store, collections[0].id(), cell.as_ref())
            .await?
            .0
            .get()
            == Some(&expected),
        "an old certificate certified a replay"
    );
    ensure!(
        CellRead::<Values>::read(&store, collections[1].id(), cell.as_ref())
            .await?
            .0
            .get()
            == Some(&bytes(value))
    );
    for collection in &collections {
        ensure!(store.marker_state(collection.id()).await?.staged.is_none());
    }
    ensure!(dedup.exists(Uuid::from_u128(1)).await?);
    counted.reset();
    ensure!(admit_registered(&counted, &dedup, &collections).await? == Admission::Fresh);
    ensure!(
        counted.durable_writes() == 0,
        "a second admit changed state"
    );
    deregistration(&store, &dedup, value, committed).await?;
    Ok(true)
}

/// Seeds the durable state after evidence lands but before the cell chunks
/// finish.
pub(crate) async fn seed_commit_evidence<S: CellStore>(
    store: &S,
    collection: &CollectionRef,
) -> Result<()> {
    let marker = store
        .marker_state(collection.id())
        .await?
        .staged
        .ok_or_else(|| color_eyre::eyre::eyre!("evidence needs a staged attempt"))?;
    write_evidence(store, collection, &marker).await?;
    Ok(())
}

/// Writes the Committed row of `marker` and keeps its Staged row. This is the
/// state after the first chunk of a split promote.
pub(crate) async fn write_evidence<S: CellStore>(
    store: &S,
    collection: &CollectionRef,
    marker: &EventMarker,
) -> Result<(), S::Error> {
    store
        .commit_provisional(collection, &evidence_only(marker), &[])
        .await?;
    store
        .write_provisional(collection, ProvisionalStage::marker_only(marker))
        .await
}

/// A later attempt cannot commit residue from a collection that left the
/// registry.
async fn deregistration<S: CellStore>(
    store: &S,
    dedup: &MemoryDeduplicationStore,
    value: u8,
    committed: bool,
) -> Result<()> {
    use crate::state::cell::{Committed, ProvisionalWrite};
    use crate::state::marker::EventMarker;
    use crate::state::tests::cell_suite::{bytes, value_cell};
    use color_eyre::eyre::ensure;

    let key = StateKey::new(Uuid::new_v4(), Arc::from("deregistered"));
    let collections = collection_pair(&key)?;
    let touched: Arc<[_]> = collections
        .iter()
        .map(|c| (c.id().state_type(), c.id().name().clone()))
        .collect();
    let dedup_id = Uuid::new_v4();
    let event = EventRef::Message { dedup_id };
    let writes = [(
        value_cell(),
        ProvisionalWrite::new(Some(bytes(value)), Committed::new(None), event),
    )];
    let marker = EventMarker::frozen(
        event,
        &writes,
        Vec::new(),
        &evidence(touched, Some(dedup_id)),
    );
    for collection in &collections {
        store
            .write_provisional(collection, listed(&marker, &writes)?)
            .await?;
    }
    if committed {
        store
            .commit_provisional(&collections[0], &marker, &writes)
            .await?;
    }
    ensure!(admit_registered(store, dedup, &collections[..1]).await? == Admission::Fresh);
    let residue = store.marker_state(collections[1].id()).await?;
    ensure!(
        residue.staged.is_some() != committed,
        "admit did not apply the registration rule"
    );

    let next = [(
        value_cell(),
        ProvisionalWrite::new(
            Some(bytes(value.wrapping_add(1))),
            Committed::new(committed.then(|| bytes(value))),
            event,
        ),
    )];
    let marker = EventMarker::frozen(
        event,
        &next,
        Vec::new(),
        &evidence(
            [(StateType::Application, collections[0].id().name().clone())].into(),
            marker.dedup(),
        ),
    );
    store
        .write_provisional(&collections[0], listed(&marker, &next)?)
        .await?;
    store
        .commit_provisional(&collections[0], &marker, &next)
        .await?;
    let expected = committed.then(|| bytes(value));
    ensure!(
        CellRead::<Values>::read(store, collections[1].id(), value_cell().as_ref())
            .await?
            .0
            .into_inner()
            == expected,
        "a replay certified residue from another attempt"
    );
    ensure!(admit_registered(store, dedup, &collections).await? == Admission::Fresh);
    ensure!(
        store
            .marker_state(collections[1].id())
            .await?
            .staged
            .is_none()
    );
    ensure!(
        CellRead::<Values>::read(store, collections[1].id(), value_cell().as_ref())
            .await?
            .0
            .into_inner()
            == expected
    );
    Ok(())
}

fn collection_pair(key: &StateKey) -> Result<[CollectionRef; 2]> {
    let [a, b] = ["a", "b"].map(|name| {
        StateName::try_new(name).map(|name| {
            CollectionRef::new(
                CollectionId::new(key.clone(), StateType::Application, name),
                None,
            )
        })
    });
    Ok([a?, b?])
}
