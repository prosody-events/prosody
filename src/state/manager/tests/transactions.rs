//! A decision must finish every member, even before the first promotion.

use super::*;
use crate::state::CommitDecision;
use crate::state::resolve::resolve_event_marker;
use crate::state::tests::support::stage_one_attempt;
use color_eyre::eyre::eyre;

/// Only selection upgrades V5. Every V6 assignment requires the row.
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
    manager.recover(&timers, &shutdown.subscribe()).await?;
    ensure!(db.pending(segment, None).await?.is_none());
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
    selected.recover(&timers, &shutdown.subscribe()).await?;
    ensure!(db.pending(segment, None).await? == Some(Vec::new()));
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
            stage = Some(marker.stage());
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
    let decision: Decision = (members, Vec::new());
    let bytes = rmp_serde::to_vec(&decision)?;
    // A second owner can see the same decision if the first clear did not reach
    // the store.
    for _ in [false, true] {
        db.pending(segment, Some(&bytes)).await?;
        manager.recover(&timers, &shutdown.subscribe()).await?;
        ensure!(db.pending(segment, None).await? == Some(Vec::new()));
        for id in &retired {
            ensure!(db.exists(*id).await?);
        }
        for (id, value) in &expected {
            ensure!(store.marker_state(id).await?.staged.is_none());
            let actual = CellRead::<Values>::read(&store, id, value_cell().as_ref())
                .await?
                .0;
            ensure!(actual.get().map(AsRef::as_ref) == Some(&[*value][..]));
        }
    }
    shutdown.send_replace(ShutdownPhase::Cancelling);
    Ok(true)
}
