//! Admission preserves committed values across crashes, registry changes, and
//! replays.

use super::*;
use crate::codec::JsonCodec;
use crate::error::{ErrorCategory, RetryAlert};
use crate::state::backend::AdmissionChecks;
use crate::state::cell::Values;
use crate::state::fjall::test_db::cold_marker_checks;
use crate::state::marker::decode_marker_payload;
use crate::state::marker::{EventMarker, MarkerVersion};
use crate::state::memory::{MemoryCellStore, MemoryCells};
use crate::state::store::CellRead;
use crate::state::tests::support::listed;
use crate::state::tests::support::{MemoryDeduplicationStore, evidence, run_admit_soundness};
use crate::state::{CollectionId, CollectionRef, StateName, StateType};
use crate::telemetry::Telemetry;
use crate::test_util::TEST_RUNTIME;
use crate::timers::Trigger;
use crate::timers::store::adapter::TableAdapter;
use crate::timers::store::memory::InMemoryTriggerStore;
use crate::timers::test_support::retirement_trace;
use color_eyre::Result;
use quickcheck::QuickCheck;

use crate::state::TimerEventRef;
use crate::state::cell::{Committed, ProvisionalWrite};
use crate::state::descriptor::value_state;
use crate::state::registry::CollectionDef;
use crate::state::tests::cell_suite::{FailingCellStore, Poison, bytes, value_cell};
use crate::state::tests::support::write_evidence;
use crate::timers::TimerType;
use crate::timers::datetime::CompactDateTime;
use crate::timers::store::memory::memory_store;
use crate::timers::test_support::{setup_timer_manager_with_store, test_segment};
use color_eyre::eyre::ensure;
use std::time::Duration;
use tokio::time::timeout;

use tracing::Span;
use uuid::Uuid;

#[test]
fn prop_admit_soundness() {
    fn property(value: u8, committed: bool) -> Result<bool> {
        TEST_RUNTIME.block_on(run_admit_soundness(
            MemoryCellStore::new(MemoryCells::new()),
            MemoryDeduplicationStore::new(),
            value,
            committed,
        ))
    }
    QuickCheck::new().quickcheck(property as fn(u8, bool) -> Result<bool>);
}

/// Legacy admission follows the old source evidence. Retirement repairs both
/// timer indexes.
async fn legacy_and_timer_residue(value: u8, mode: u8) -> Result<bool> {
    let store = MemoryCellStore::new(MemoryCells::new());
    let dedup = MemoryDeduplicationStore::new();
    let mut registry = CollectionDefRegistry::default();
    registry.register(&value_state::<JsonCodec>("a"), CollectionDef::new(None))?;
    let checks = cold_marker_checks()?;
    let key = StateKey::new(Uuid::new_v4(), Arc::from("legacy"));
    let collection = CollectionRef::new(
        CollectionId::new(
            key.clone(),
            StateType::Application,
            StateName::try_new("a")?,
        ),
        None,
    );
    let manager = test_manager(
        store.clone(),
        dedup.clone(),
        Arc::new(registry),
        key.segment_id,
        checks.clone(),
        (),
    );
    let timer_store = memory_store(test_segment("admit", 300_u32));
    let (_stream, timers, shutdown) = setup_timer_manager_with_store(
        timer_store.clone(),
        ShutdownPhase::default(),
        &Telemetry::new(),
    )
    .await?;
    let time = CompactDateTime::now()?.add_duration(CompactDuration::new(30))?;
    let trigger = Trigger::with_tag(
        key.key.clone(),
        time,
        TimerType::Application,
        i32::from(value),
        Span::current(),
    );
    let variant = mode % 5;
    let event = if variant < 2 {
        EventRef::Message {
            dedup_id: Uuid::new_v4(),
        }
    } else {
        EventRef::Timer(TimerEventRef::new(trigger.timer_type, time, trigger.tag))
    };
    let committed = variant != 0 && variant != 2;
    if let EventRef::Message { dedup_id } = event {
        if committed {
            dedup.insert(dedup_id).await?;
        }
    } else {
        seed_legacy_timer(&timers, &timer_store, &trigger, variant).await?;
    }

    let writes = [(
        value_cell(),
        ProvisionalWrite::new(
            Some(bytes(value)),
            Committed::new(Some(bytes(value.wrapping_add(1)))),
            event,
        ),
    )];
    // Frozen V1 payload: one empty coordinate in section 0, no clears.
    let legacy = decode_marker_payload(
        event,
        &[0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0],
        MarkerVersion::V1,
        None,
    )?;
    store
        .write_provisional(&collection, listed(&legacy, &writes)?)
        .await?;
    ensure!(
        manager
            .admit(key.key.clone(), &timers, &shutdown.subscribe())
            .await
            == Admission::Fresh
    );
    ensure!(checks.contains(&key.key).await?);
    ensure!(store.marker_state(collection.id()).await?.staged.is_none());
    let expected = bytes(value.wrapping_add(u8::from(!committed)));
    ensure!(
        CellRead::<Values>::read(&store, collection.id(), value_cell().as_ref())
            .await?
            .0
            .get()
            == Some(&expected),
        "legacy admission changed the commit decision"
    );
    ensure!(
        manager
            .admit(key.key.clone(), &timers, &shutdown.subscribe())
            .await
            == Admission::Fresh
    );
    shutdown.send_replace(ShutdownPhase::Cancelling);
    legacy_deregistration(value).await?;
    retire_timer_residue(value, mode, store, dedup).await?;
    Ok(true)
}

/// Seeds the old timer source, including a partial replacement.
async fn seed_legacy_timer(
    timers: &TimerManager<TableAdapter<InMemoryTriggerStore>>,
    store: &TableAdapter<InMemoryTriggerStore>,
    trigger: &Trigger,
    variant: u8,
) -> Result<()> {
    use crate::timers::store::operations::TriggerOperations;
    if variant != 4 {
        timers.schedule_trigger(trigger.clone()).await?;
        if variant >= 3 {
            store
                .operations()
                .delete_key_trigger(trigger.timer_type, &trigger.key, trigger.time)
                .await?;
        }
        if variant == 3 {
            let mut replacement = trigger.clone();
            replacement.tag += 1_i32;
            store.operations().upsert_key_trigger(replacement).await?;
        }
    }
    Ok(())
}

#[test]
fn prop_legacy_and_timer_admit_soundness() -> Result<()> {
    fn property(value: u8, mode: u8) -> Result<bool> {
        TEST_RUNTIME.block_on(legacy_and_timer_residue(value, mode))
    }
    assert!(
        property(1, 7)?,
        "committed attempts at one coordinate must retire together"
    );
    QuickCheck::new().quickcheck(property as fn(u8, u8) -> Result<bool>);
    Ok(())
}

/// Admission removes discovered V1 markers before a later delivery can record
/// their dedup id.
async fn legacy_deregistration(value: u8) -> Result<()> {
    use crate::state::cell::{Committed, ProvisionalWrite};
    use crate::state::marker::decode_marker_payload;
    use crate::state::tests::cell_suite::{bytes, value_cell};
    use crate::state::tests::support::admit_registered;
    use color_eyre::eyre::ensure;
    use uuid::Uuid;

    let store = MemoryCellStore::new(MemoryCells::new());
    let dedup = MemoryDeduplicationStore::new();
    let key = StateKey::new(Uuid::new_v4(), Arc::from("legacy-deregistered"));
    let a = CollectionRef::new(
        CollectionId::new(
            key.clone(),
            StateType::Application,
            StateName::try_new("a")?,
        ),
        None,
    );
    let b = CollectionRef::new(
        CollectionId::new(key, StateType::Application, StateName::try_new("b")?),
        None,
    );
    let collections = [a, b];
    let touched: Arc<[_]> = collections
        .iter()
        .map(|c| (c.id().state_type(), c.id().name().clone()))
        .collect();
    let dedup_id = Uuid::new_v4();
    let event = EventRef::Message { dedup_id };
    let older = EventRef::Message {
        dedup_id: Uuid::new_v4(),
    };
    let evidence = EventMarker::frozen(older, &[], Vec::new(), &evidence(touched, None));
    store
        .commit_provisional(&collections[0], &evidence, &[])
        .await?;
    let writes = [(
        value_cell(),
        ProvisionalWrite::new(
            Some(bytes(value)),
            Committed::new(Some(bytes(value.wrapping_add(1)))),
            event,
        ),
    )];
    let marker = decode_marker_payload(
        event,
        &[0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0],
        MarkerVersion::V1,
        None,
    )?;
    for collection in &collections {
        store
            .write_provisional(collection, listed(&marker, &writes)?)
            .await?;
    }
    ensure!(admit_registered(&store, &dedup, &collections[..1]).await? == Admission::Fresh);
    ensure!(
        store
            .marker_state(collections[1].id())
            .await?
            .staged
            .is_none(),
        "admit kept the uncommitted legacy marker"
    );
    ensure!(
        store
            .provisional_cell_at(collections[1].id(), &value_cell())
            .await?
            .is_some(),
        "the legacy cell must remain orphaned"
    );
    dedup.insert(dedup_id).await?;
    ensure!(admit_registered(&store, &dedup, &collections).await? == Admission::Fresh);
    ensure!(
        CellRead::<Values>::read(&store, collections[1].id(), value_cell().as_ref())
            .await?
            .0
            .get()
            == Some(&bytes(value.wrapping_add(1))),
        "an orphan cell exposed uncommitted data"
    );
    Ok(())
}

/// A rejected stage and a promote that shutdown stops remove the admission
/// proof. A complete promote keeps it.
async fn run_admission_proof(mode: u8, value: u8) -> Result<bool> {
    use crate::state::registry::CollectionDef;
    use crate::state::session::StageResult;
    use crate::state::session::sealed::restore;
    use crate::state::tests::cell_suite::{FailingCellStore, Poison, value_cell};
    use crate::state::tests::support::stage_one_attempt;
    use crate::timers::test_support::setup_timer_manager;
    use color_eyre::eyre::ensure;
    use uuid::Uuid;

    let outcome = mode % 3;
    let raw = MemoryCellStore::new(MemoryCells::new());
    let cell = FailingCellStore::with_handle(raw.clone(), Arc::default());
    let checks = cold_marker_checks()?;
    let key = StateKey::new(Uuid::new_v4(), Arc::from("proof"));
    let mut registry = CollectionDefRegistry::default();
    let names = [StateName::try_new("a")?, StateName::try_new("b")?];
    for name in &names {
        registry.register(
            &value_state::<JsonCodec>(name.as_str()),
            CollectionDef::new(None),
        )?;
    }
    let manager = test_manager(
        cell.clone(),
        MemoryDeduplicationStore::new(),
        Arc::new(registry),
        key.segment_id,
        checks.clone(),
        (),
    );
    let (_stream, timers, shutdown) = setup_timer_manager().await?;
    for _ in 0_u8..2 {
        ensure!(
            manager
                .admit(key.key.clone(), &timers, &shutdown.subscribe())
                .await
                == Admission::Fresh
        );
        ensure!(checks.contains(&key.key).await?);
        let (_cancel, cancel) = watch::channel(false);
        let scope = manager.session(
            key.key.clone(),
            EventRef::Message {
                dedup_id: Uuid::new_v4(),
            },
            TerminationWatch::new(shutdown.subscribe(), cancel),
        );
        let session = scope.handle();
        for name in &names {
            session
                .seed(StateType::Application, name, &value_cell(), Some(&[value]))
                .await;
        }
        let rejected = outcome == 0;
        if rejected {
            cell.set_poison(Some(Poison::WriteProvisional(
                names[0].clone(),
                ErrorCategory::Permanent,
            )));
        }
        let alert = RetryAlert::default();
        let stage = stage_one_attempt(&session).await?;
        if rejected {
            ensure!(matches!(stage, StageResult::Rejected(_)));
            ensure!(restore(Some(stage), &alert, || false).await.is_some());
        } else {
            let StageResult::Staged(staged) = stage else {
                return Ok(false);
            };
            ensure!(staged.promote(&alert, || outcome == 1).await.is_some() == (outcome == 2));
        }
        cell.set_poison(None);
        ensure!(
            checks.contains(&key.key).await? == (outcome == 2),
            "a stage result that did not promote kept its admission proof"
        );
        ensure!(
            manager
                .admit(key.key.clone(), &timers, &shutdown.subscribe())
                .await
                == Admission::Fresh
        );
        for name in &names {
            let id = CollectionId::new(key.clone(), StateType::Application, name.clone());
            ensure!(raw.marker_state(&id).await?.staged.is_none());
        }
    }
    shutdown.send_replace(ShutdownPhase::Cancelling);
    Ok(true)
}

#[test]
fn prop_only_a_complete_promote_keeps_admission_proof() {
    fn property(mode: u8, value: u8) -> Result<bool> {
        TEST_RUNTIME.block_on(run_admission_proof(mode, value))
    }
    QuickCheck::new().quickcheck(property as fn(u8, u8) -> Result<bool>);
}

async fn retire_timer_residue(
    value: u8,
    mode: u8,
    store: MemoryCellStore,
    dedup: MemoryDeduplicationStore,
) -> Result<()> {
    use crate::state::TimerEventRef;
    use crate::state::descriptor::value_state;
    use crate::state::registry::CollectionDef;
    use color_eyre::eyre::ensure;
    use uuid::Uuid;
    let retire_replacement = value & 1 != 0;
    Box::pin(retirement_trace(
        mode,
        i32::from(value),
        retire_replacement,
        |timers, trigger| async move {
            let key = StateKey::new(Uuid::new_v4(), trigger.key.clone());
            let mut registry = CollectionDefRegistry::default();
            for name in ["a", "b"]
                .into_iter()
                .take(1 + usize::from(retire_replacement))
            {
                registry.register(&value_state::<JsonCodec>(name), CollectionDef::new(None))?;
            }
            // Seed the old attempt in the first discovered collection.
            for (index, (_, name)) in registry.collections().enumerate() {
                let collection = CollectionRef::new(
                    CollectionId::new(key.clone(), StateType::Application, name.clone()),
                    None,
                );
                let event = EventRef::Timer(TimerEventRef::new(
                    trigger.timer_type,
                    trigger.time,
                    trigger.tag + i32::try_from(index)?,
                ));
                let marker =
                    EventMarker::frozen(event, &[], Vec::new(), &evidence([].into(), None));
                store.commit_provisional(&collection, &marker, &[]).await?;
            }
            let manager = test_manager(store, dedup, Arc::new(registry), key.segment_id, (), ());
            let (_tx, shutdown) = watch::channel(ShutdownPhase::default());
            ensure!(manager.admit(key.key, &timers, &shutdown).await == Admission::Fresh);
            Ok(())
        },
    ))
    .await?;
    Ok(())
}

/// An owner stops after it replaced the evidence of one collection. The late
/// promote of the event then becomes visible in the other collection. The next
/// admission commits both collections, because no stage was restored yet.
#[tokio::test(start_paused = true)]
async fn a_stopped_admission_cannot_split_a_late_promote() -> Result<()> {
    use crate::state::tests::support::admit_registered;

    let raw = MemoryCellStore::new(MemoryCells::new());
    let dedup = MemoryDeduplicationStore::new();
    let key = StateKey::new(Uuid::new_v4(), Arc::from("late"));
    let names = [StateName::try_new("a")?, StateName::try_new("b")?];
    let collections = names.clone().map(|name| {
        CollectionRef::new(
            CollectionId::new(key.clone(), StateType::Application, name),
            None,
        )
    });
    let dedup_id = Uuid::new_v4();
    let event = EventRef::Message { dedup_id };
    let writes = [(
        value_cell(),
        ProvisionalWrite::new(Some(bytes(2)), Committed::new(Some(bytes(1))), event),
    )];
    let touched = names.clone().map(|name| (StateType::Application, name));
    let evidence = evidence(touched.into(), Some(dedup_id));
    let marker = EventMarker::frozen(event, &writes, Vec::new(), &evidence);
    for collection in &collections {
        raw.write_provisional(collection, listed(&marker, &writes)?)
            .await?;
    }

    let [_, late] = &names;
    let poison = Poison::Evidence(late.clone(), ErrorCategory::Transient);
    let stopped = FailingCellStore::with_handle(raw.clone(), Arc::default());
    stopped.set_poison(Some(poison));
    let admission = admit_registered(&stopped, &dedup, &collections);
    let stopped = timeout(Duration::from_secs(600), Box::pin(admission)).await;
    ensure!(
        stopped.is_err(),
        "the admission finished without its evidence write"
    );

    // The stage of the late collection stays until its promote ends.
    write_evidence(&raw, &collections[1], &marker).await?;
    admit_registered(&raw, &dedup, &collections).await?;
    ensure!(dedup.exists(dedup_id).await?, "the evidence did not count");
    for collection in &collections {
        let (value, _) =
            CellRead::<Values>::read(&raw, collection.id(), value_cell().as_ref()).await?;
        ensure!(
            value.get() == Some(&bytes(2)),
            "the finished event lost its write to {}",
            collection.id().name().as_str()
        );
    }
    Ok(())
}
