//! A decision must finish every member, even before the first promotion.

use super::*;
use crate::state::CommitDecision;
use crate::state::resolve::resolve_event_marker;
use crate::state::tests::support::stage_one_attempt;
use color_eyre::eyre::eyre;

/// All owners require a decision row. Only selected inputs start a worker.
#[tokio::test]
async fn transaction_upgrade_survives_deselection() -> Result<()> {
    let store = MemoryCellStore::new(MemoryCells::new());
    let db = MemoryDeduplicationStore::new();
    let layout = test_segment("upgrade", 300_u32);
    let segment = layout.id;
    let triggers = memory_store(layout);
    let manager = test_manager(store.clone(), db.clone(), Arc::default(), segment, (), ());
    let telemetry = Telemetry::new();
    let (_stream, timers, shutdown) =
        setup_timer_manager_with_store(triggers.clone(), ShutdownPhase::default(), &telemetry)
            .await?;
    ensure!(
        manager
            .recover(&timers, &shutdown.subscribe())
            .await?
            .is_none()
    );
    ensure!(db.pending(segment, None).await? == Some(Vec::new()));
    shutdown.send_replace(ShutdownPhase::Cancelling);

    let (_selected, timers, shutdown) =
        setup_timer_manager_with_store(triggers.clone(), ShutdownPhase::default(), &telemetry)
            .await?;
    ensure!(timers.acquired_segment().0 == SegmentVersion::V6);
    let mut selected = test_manager(
        store.clone(),
        db.clone(),
        manager.inner.registry.clone(),
        segment,
        (),
        (),
    );
    Arc::get_mut(&mut selected.inner)
        .ok_or_else(|| eyre!("shared manager"))?
        .selected = true;
    let worker = selected
        .recover(&timers, &shutdown.subscribe())
        .await?
        .ok_or_else(|| eyre!("no worker"))?;
    ensure!(db.pending(segment, None).await? == Some(Vec::new()));
    let key = Key::from("active");
    let owner = shutdown.subscribe();
    ensure!(selected.admit(key.clone(), &timers, &owner).await == Admission::Fresh);
    worker.abort();
    ensure!(worker.await.is_err_and(|error| error.is_cancelled()));
    ensure!(selected.admit(key, &timers, &owner).await == Admission::Abandoned);
    shutdown.send_replace(ShutdownPhase::Cancelling);

    let (_next, timers, shutdown) =
        setup_timer_manager_with_store(triggers, ShutdownPhase::default(), &telemetry).await?;
    ensure!(timers.acquired_segment().0 == SegmentVersion::V6);
    let missing = test_manager(
        store.clone(),
        MemoryDeduplicationStore::new(),
        manager.inner.registry.clone(),
        segment,
        (),
        (),
    );
    ensure!(
        missing
            .recover(&timers, &shutdown.subscribe())
            .await
            .is_err()
    );
    manager.recover(&timers, &shutdown.subscribe()).await?;
    shutdown.send_replace(ShutdownPhase::Cancelling);
    Ok(())
}

#[test]
fn prop_transaction_recovers_partial_promotions() {
    fn property(mut items: Vec<(u8, u8)>) -> Result<bool> {
        items.truncate(6);
        // Include one untouched stage and one partial promotion in every batch.
        items.extend([(0, 0), (1, 1)]);
        TEST_RUNTIME.block_on(restart(items))
    }
    QuickCheck::new().quickcheck(property as fn(Vec<(u8, u8)>) -> Result<bool>);
}

async fn restart(items: Vec<(u8, u8)>) -> Result<bool> {
    let store = MemoryCellStore::new(MemoryCells::new());
    let db = MemoryDeduplicationStore::new();
    let mut layout = test_segment("decisions", 300_u32);
    layout.version = SegmentVersion::V6;
    let segment = layout.id;
    let triggers = memory_store(layout);
    let names = [StateName::try_new("x")?, StateName::try_new("y")?];
    let mut registry = CollectionDefRegistry::default();
    for name in &names {
        registry.register(
            &value_state::<JsonCodec>(name.as_str()),
            CollectionDef::new(None),
        )?;
    }
    let manager = test_manager(
        store.clone(),
        db.clone(),
        Arc::new(registry),
        segment,
        (),
        (),
    );
    let (_stream, timers, shutdown) =
        setup_timer_manager_with_store(triggers, ShutdownPhase::default(), &Telemetry::new())
            .await?;
    // A new owner must recover the batch even after deselection.
    let mut members = Vec::new();
    let mut expected = Vec::new();
    let mut retired = Vec::new();
    for (index, (value, mask)) in items.into_iter().enumerate() {
        let key = Key::from(index.to_string());
        let dedup_id = Uuid::new_v4();
        let event = EventRef::Message { dedup_id };
        let (_tx, cancel) = watch::channel(false);
        let scope = manager.session(
            key.clone(),
            event,
            TerminationWatch::new(shutdown.subscribe(), cancel),
        );
        let session = scope.handle();
        for name in &names {
            session
                .seed(StateType::Application, name, &value_cell(), Some(&[value]))
                .await;
        }
        drop(stage_one_attempt(&session).await?);
        let mut stage = None;
        for (i, name) in names.iter().enumerate() {
            let id = CollectionId::new(
                StateKey::new(segment, key.clone()),
                StateType::Application,
                name.clone(),
            );
            let marker = store
                .marker_state(&id)
                .await?
                .staged
                .ok_or_else(|| eyre!("missing stage"))?;
            stage = Some(marker.decision());
            expected.push((id.clone(), value));
            if mask & (1 << i) != 0 {
                resolve_event_marker(
                    &store,
                    &CollectionRef::new(id, None),
                    &marker,
                    CommitDecision::Committed,
                )
                .await?;
            }
        }
        retired.push(dedup_id);
        members.push((key, stage, vec![event]));
    }
    let clean = Uuid::new_v4();
    retired.push(clean);
    members.push((
        Key::from("clean"),
        None,
        vec![EventRef::Message { dedup_id: clean }],
    ));
    let decision: Decision = (members, Default::default());
    let bytes = rmp_serde::to_vec(&decision)?;
    // A second owner can see the same decision if the first clear did not reach
    // the store.
    for superseded in [false, true] {
        if superseded {
            supersede(&store, &mut expected[0], shutdown.subscribe()).await?;
        }
        db.pending(segment, Some(&bytes)).await?;
        manager.recover(&timers, &shutdown.subscribe()).await?;
        ensure!(db.pending(segment, None).await? == Some(Vec::new()));
        for id in &retired {
            ensure!(db.exists(*id).await?);
        }
        check_cells(&store, &expected).await?;
    }
    shutdown.send_replace(ShutdownPhase::Cancelling);
    Ok(true)
}

/// A saved stage requires evidence for every collection and every fresh cell.
#[tokio::test]
async fn transaction_keeps_incomplete_decision() -> Result<()> {
    for missing_marker in [false, true] {
        let store = MemoryCellStore::new(MemoryCells::new());
        let db = MemoryDeduplicationStore::new();
        let mut layout = test_segment("incomplete", 300_u32);
        layout.version = SegmentVersion::V6;
        let segment = layout.id;
        let names = [StateName::try_new("left")?, StateName::try_new("right")?];
        let mut registry = CollectionDefRegistry::default();
        for name in &names {
            registry.register(
                &value_state::<JsonCodec>(name.as_str()),
                CollectionDef::new(None),
            )?;
        }
        let manager = test_manager(
            store.clone(),
            db.clone(),
            Arc::new(registry),
            segment,
            (),
            (),
        );
        let (_stream, timers, shutdown) = setup_timer_manager_with_store(
            memory_store(layout),
            ShutdownPhase::default(),
            &Telemetry::new(),
        )
        .await?;
        let key = Key::from("k");
        let dedup_id = Uuid::new_v4();
        let event = EventRef::Message { dedup_id };
        let (_tx, cancel) = watch::channel(false);
        let scope = manager.session(
            key.clone(),
            event,
            TerminationWatch::new(shutdown.subscribe(), cancel),
        );
        let session = scope.handle();
        for name in &names {
            session
                .seed(StateType::Application, name, &value_cell(), Some(b"a"))
                .await;
        }
        drop(stage_one_attempt(&session).await?);
        let id = CollectionId::new(
            StateKey::new(segment, key.clone()),
            StateType::Application,
            names[1].clone(),
        );
        let stage = store
            .marker_state(&id)
            .await?
            .staged
            .ok_or_else(|| eyre!("missing setup"))?
            .decision();
        let collection = CollectionRef::new(id, None);
        if missing_marker {
            store.abort_provisional(&collection, &[]).await?;
        } else {
            store
                .write_resolved(&collection, &[(value_cell(), None)], &[])
                .await?;
        }
        let decision: Decision = (vec![(key, Some(stage), vec![event])], Default::default());
        let bytes = rmp_serde::to_vec(&decision)?;
        db.pending(segment, Some(&bytes)).await?;
        ensure!(
            manager
                .recover(&timers, &shutdown.subscribe())
                .await
                .is_err(),
            "accepted incomplete stage, missing marker = {missing_marker}"
        );
        ensure!(!db.exists(dedup_id).await?);
        ensure!(db.pending(segment, None).await? == Some(bytes));
        shutdown.send_replace(ShutdownPhase::Cancelling);
    }
    Ok(())
}

async fn check_cells(store: &MemoryCellStore, expected: &[(CollectionId, u8)]) -> Result<()> {
    for (id, value) in expected {
        ensure!(store.marker_state(id).await?.staged.is_none());
        let actual = CellRead::<Values>::read(store, id, value_cell().as_ref())
            .await?
            .0;
        ensure!(actual.get().map(AsRef::as_ref) == Some(&[*value][..]));
    }
    Ok(())
}

async fn supersede(
    store: &MemoryCellStore,
    entry: &mut (CollectionId, u8),
    shutdown: watch::Receiver<ShutdownPhase>,
) -> Result<()> {
    let mut registry = CollectionDefRegistry::default();
    registry.register(
        &value_state::<JsonCodec>(entry.0.name().as_str()),
        CollectionDef::new(None),
    )?;
    let manager = test_manager(
        store.clone(),
        MemoryDeduplicationStore::new(),
        Arc::new(registry),
        entry.0.state_key().segment_id,
        (),
        (),
    );
    // Another event commits on one key before the owner clears the
    // decision.
    let (id, value) = entry;
    *value = value.wrapping_add(1);
    let (_keep, cancel) = watch::channel(false);
    let scope = manager.session(
        id.state_key().key.clone(),
        EventRef::Message {
            dedup_id: Uuid::new_v4(),
        },
        TerminationWatch::new(shutdown, cancel),
    );
    let session = scope.handle();
    session
        .seed(
            StateType::Application,
            id.name(),
            &value_cell(),
            Some(&[*value]),
        )
        .await;
    drop(stage_one_attempt(&session).await?);
    let markers = store.marker_state(id).await?;
    let previous = markers
        .committed
        .ok_or_else(|| eyre!("missing earlier commit"))?;
    let marker = markers
        .staged
        .ok_or_else(|| eyre!("missing replacement stage"))?;
    let saved = (previous.stage, previous.touched);
    finish_stage(store, id.state_key().clone(), &saved, true).await?;
    ensure!(store.marker_state(id).await?.staged.as_ref() == Some(&marker));
    resolve_event_marker(
        store,
        &CollectionRef::new(id.clone(), None),
        &marker,
        CommitDecision::Committed,
    )
    .await?;
    Ok(())
}
