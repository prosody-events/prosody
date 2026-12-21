//! Admission repairs residue before a dispatch.

use super::*;
use crate::consumer::partition::Stop;
use crate::consumer::partition::dispatch::Services;

/// A failed marker read preserves uncertified sibling stages. An ordinary
/// dispatch can continue, but the next event must repeat admission.
async fn repaired_dispatch(poisoned: bool) -> Result<()> {
    use crate::codec::JsonCodec;
    use crate::consumer::Keyed;
    use crate::consumer::message::UncommittedEvent;
    use crate::consumer::middleware::deduplication::{DedupIdentity, dedup_uuid_for_message};
    use crate::consumer::partition::dispatch::process_event;
    use crate::state::descriptor::value_state;
    use crate::state::tests::cell_suite::{FailingCellStore, Poison, value_cell};

    let cell =
        FailingCellStore::with_handle(MemoryCellStore::new(MemoryCells::new()), Arc::default());
    let dedup = MemoryDeduplicationStore::new();
    let mut registry = CollectionDefRegistry::default();
    registry.register(&cart(), CollectionDef::new(None))?;
    registry.register(&value_state::<JsonCodec>("other"), CollectionDef::new(None))?;
    let checks = cold_marker_checks()?;
    let segment = Uuid::new_v4();
    let manager = test_manager(
        cell.clone(),
        dedup.clone(),
        Arc::new(registry),
        segment,
        checks.clone(),
        MemoryLoader::<Value>::new(),
    );
    let (_stream, timers, shutdown) = setup_timer_manager().await?;
    let tracker = make_offset_tracker();
    let message = create_test_message()?;
    let key = message.key().clone();
    let state_key = StateKey::new(segment, key.clone());
    let names = [StateName::try_new("cart")?, StateName::try_new("other")?];
    let (_cancel, cancel) = channel(false);
    let scope = manager.session(
        key.clone(),
        EventRef::Message {
            dedup_id: Uuid::new_v4(),
        },
        TerminationWatch::new(shutdown.subscribe(), cancel),
    );
    let session = scope.handle();
    for name in &names {
        session
            .seed(StateType::Application, name, &value_cell(), Some(&[1]))
            .await;
    }
    ensure!(matches!(
        stage_one_attempt(&session).await?,
        StageResult::Staged(_)
    ));
    scope.end().await;
    if poisoned {
        cell.set_poison(Some(Poison::Limited(
            Box::new(Poison::MarkerRead(ErrorCategory::Permanent)),
            1,
        )));
    }

    let identity = DedupIdentity {
        version: "1",
        group_id: "test",
        topic: "test-topic",
        partition: 0,
    };
    let id = dedup_uuid_for_message(identity, &message);
    let message = message.into_uncommitted(tracker.take(0).await?);
    let probe = ProbeHandler::ok(0);
    let log = probe.log.clone();
    let handler = LeafHandler::new(probe);
    Box::pin(process_event(
        UncommittedEvent::Message(message),
        &handler,
        Services {
            shutdown_rx: &shutdown.subscribe(),
            timer_manager: &timers,
            state_manager: &manager,
            stop: &Stop::new("test-topic".into(), 0),
        },
        identity,
        SpanRelation::default(),
    ))
    .await;
    ensure!(log.lock().len() == 2, "admission blocked the next event");
    ensure!(dedup.exists(id).await?);
    ensure!(
        checks.contains(&key).await? != poisoned,
        "the admission proof disagrees with the marker reads"
    );
    for name in names {
        let id = CollectionId::new(state_key.clone(), StateType::Application, name);
        ensure!(
            cell.marker_state(&id).await?.staged.is_some() == poisoned,
            "a rollback requires a complete set of sibling markers"
        );
    }
    ensure!(
        manager
            .admit(key.clone(), &timers, &shutdown.subscribe())
            .await
            == Admission::Fresh
            && checks.contains(&key).await?,
        "a complete admission must restore the proof"
    );
    ensure!(
        tracker.shutdown().await.is_some(),
        "admission did not commit the source"
    );
    shutdown.send_replace(ShutdownPhase::Cancelling);
    Ok(())
}

#[test]
fn prop_admit_dispatch_soundness() {
    use crate::test_util::GlobalMetrics;
    use std::sync::LazyLock;
    static METRICS: LazyLock<GlobalMetrics> = LazyLock::new(GlobalMetrics::install_global);
    fn property(poisoned: bool) -> Result<()> {
        TEST_RUNTIME.block_on(async {
            let count = || -> Result<i64> {
                Ok(METRICS
                    .points("prosody.state.admission.corrupt_marker")?
                    .iter()
                    .map(|(_, count)| count)
                    .sum())
            };
            let before = count()?;
            Box::pin(repaired_dispatch(poisoned)).await?;
            ensure!(
                count()? - before == i64::from(poisoned),
                "admission counted the wrong number of corrupt marker reads"
            );
            Ok(())
        })
    }
    QuickCheck::new().quickcheck(property as fn(bool) -> Result<()>);
}
