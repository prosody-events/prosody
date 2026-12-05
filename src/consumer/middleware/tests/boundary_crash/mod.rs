//! Admission and the duplicate filter preserve one committed handler effect.

use super::*;
use crate::consumer::middleware::deduplication::{
    DeduplicationHandler, DeduplicationStore, MemoryDeduplicationStore,
};
use crate::consumer::middleware::tests::test_support::{GatedGuard, cart};
use crate::consumer::partition::ShutdownPhase;
use crate::error::RetryAlert;
use crate::loader::{MemoryLoader, MessageLoader};
use crate::otel::SpanRelation;
use crate::state::backend::AdmissionChecks;
use crate::state::cell::Values;
use crate::state::descriptor::Registered;
use crate::state::fjall::test_db::cold_marker_checks;
use crate::state::manager::{Admission, PartitionStateManager, test_manager};
use crate::state::memory::{MemoryCellStore, MemoryCells};
use crate::state::registry::{CollectionDef, CollectionDefRegistry};
use crate::state::session::sealed::MarkerIdentity;
use crate::state::session::{EventSession, MessageMarker, StageResult, TerminationWatch};
use crate::state::store::{CellRead, CellStore};
use crate::state::tests::support::{seal_attempt, seed_commit_evidence};
use crate::state::{
    CollectionId, CollectionRef, EventRef, StateKey, StateName, StateType, TimerEventRef,
};
use crate::test_util::TEST_RUNTIME;
use crate::timers::duration::CompactDuration;
use crate::timers::test_support::setup_timer_manager;
use color_eyre::eyre::{Result, ensure, eyre};
use quickcheck::QuickCheck;
use serde_json::{Value, json};
use std::future::Future;
use tokio::sync::watch::channel;
use uuid::Uuid;

mod admission;
mod rejection;

/// Replays a source at a selected durable cut, with a new event on either side.
async fn run(kind: u8, cut: u8, value: u8) -> Result<bool> {
    let cell = MemoryCellStore::new(MemoryCells::new());
    let dedup = MemoryDeduplicationStore::new();
    let key = StateKey::new(Uuid::new_v4(), Arc::from("user-1"));
    let collection = CollectionRef::new(
        CollectionId::new(
            key.clone(),
            StateType::Application,
            StateName::try_new("cart")?,
        ),
        None,
    );
    let mut registry = CollectionDefRegistry::default();
    registry.register(&cart(), CollectionDef::new(None))?;
    let manager = test_manager(
        cell.clone(),
        dedup.clone(),
        Arc::new(registry),
        key.segment_id,
        cold_marker_checks()?,
        MemoryLoader::<Value>::new(),
    );
    let (_stream, timers, shutdown) = setup_timer_manager().await?;
    let id = Uuid::new_v4();
    let kind = kind % 3;
    let cut = cut % 6;
    let trigger = Trigger::new(
        key.key.clone(),
        CompactDateTime::now()?.add_duration(CompactDuration::new(30))?,
        TimerType::Application,
        tracing::Span::current(),
    );
    let event = if kind == 0 {
        EventRef::Message { dedup_id: id }
    } else {
        timers.schedule_trigger(trigger.clone()).await?;
        EventRef::Timer(TimerEventRef::new(
            trigger.timer_type,
            trigger.time,
            trigger.tag,
        ))
    };
    let (_cancel, cancel) = channel(false);
    let termination = TerminationWatch::new(shutdown.subscribe(), cancel);
    let scope = manager.session(key.key.clone(), event, termination.clone());
    let session = scope.handle();
    if kind == 2 {
        session.set_reload_marker(MessageMarker::new(id));
    }
    let context = MockEventContext::new().with_session(session.clone());
    crash(&session, context, &cell, &collection, cut, value).await?;
    drop(session);
    drop(scope);
    let committed = cut >= 2;
    ensure!(
        manager
            .admit(key.key.clone(), &timers, &shutdown.subscribe())
            .await
            == Admission::Fresh
    );
    let live = match event {
        EventRef::Message { .. } => true,
        EventRef::Timer(_) => {
            timers
                .current_timer_tag(&key.key, trigger.time, trigger.timer_type)
                .await?
                == Some(trigger.tag)
        }
    };
    ensure!(
        live == (kind == 0 || !committed),
        "admit did not retire the timer source"
    );
    if kind != 1 {
        ensure!(
            dedup.exists(id).await? == committed,
            "admit did not restore the source dedup id"
        );
    }
    redeliver(
        &manager,
        &key.key,
        &termination,
        &dedup,
        Delivery {
            event,
            id,
            kind,
            value,
            committed,
            live,
        },
    )
    .await?;
    ensure!(cell.marker_state(collection.id()).await?.staged.is_none());
    shutdown.send_replace(ShutdownPhase::Cancelling);
    Ok(true)
}

struct Delivery {
    event: EventRef,
    id: Uuid,
    kind: u8,
    value: u8,
    committed: bool,
    live: bool,
}

async fn crash<S: EventSession<Loader: MessageLoader<Payload = Value>>>(
    session: &S,
    context: MockEventContext<Value, S>,
    cell: &MemoryCellStore,
    collection: &CollectionRef,
    cut: u8,
    value: u8,
) -> Result<()> {
    context
        .state(Registered::new(cart()))?
        .set(json!(value))
        .await?;
    let handler = ProbeHandler::ok(0);
    match cut {
        0 => {}
        1..=3 => {
            let stage = seal_attempt(session).await?;
            if cut == 2 {
                seed_commit_evidence(cell, collection).await?;
            }
            if cut == 3 {
                let StageResult::Staged(staged) = stage else {
                    return Err(eyre!("the handler did not stage"));
                };
                ensure!(staged.promote(&RetryAlert::default(), || false).await);
            }
        }
        4 => {
            let (guard, entered, _release, ..) = GatedGuard::new();
            let task = tokio::spawn(async move {
                let _ = end_attempt(&context, RunList::default()).await;
                settle(&handler, context, guard, Ok(0)).await;
            });
            entered.await?;
            task.abort();
            ensure!(task.await.is_err());
        }
        _ => {
            let (guard, committed, _) = RecordingGuard::new();
            let _ = end_attempt(&context, RunList::default()).await;
            settle(&handler, context, guard, Ok(0)).await;
            ensure!(committed.load(Ordering::SeqCst) == 1);
        }
    }
    Ok(())
}

async fn write_value<S: EventSession<Loader: MessageLoader<Payload = Value>>>(
    context: MockEventContext<Value, S>,
    value: u8,
) -> Result<()> {
    context
        .state(Registered::new(cart()))?
        .set(json!(value))
        .await?;
    let (guard, ..) = RecordingGuard::new();
    let _ = end_attempt(&context, RunList::default()).await;
    settle(&ProbeHandler::ok(0), context, guard, Ok(0)).await;
    Ok(())
}

async fn replay<S: EventSession<Loader: MessageLoader<Payload = Value>>>(
    context: MockEventContext<Value, S>,
    dedup: &MemoryDeduplicationStore,
    value: u8,
) -> Result<usize> {
    let handler = ProbeHandler::ok(1);
    let calls = handler.log.clone();
    let filter = DeduplicationHandler {
        inner: handler,
        store: dedup.clone(),
    };
    let result = FallibleHandler::on_message(
        &filter,
        context.clone(),
        create_test_message()?,
        DemandType::Normal,
    )
    .await;
    if matches!(result, Ok(Some(_))) {
        context
            .state(Registered::new(cart()))?
            .set(json!(value))
            .await?;
        let _ = end_attempt(&context, RunList::default()).await;
    }
    let (guard, ..) = RecordingGuard::new();
    settle(&filter, context, guard, result).await;
    Ok(calls
        .lock()
        .iter()
        .filter(|event| matches!(event, HookEvent::Handler))
        .count())
}

async fn redeliver<
    M: PartitionStateManager<Session: EventSession<Loader: MessageLoader<Payload = Value>>>,
>(
    manager: &M,
    key: &crate::Key,
    termination: &TerminationWatch,
    dedup: &MemoryDeduplicationStore,
    delivery: Delivery,
) -> Result<()> {
    let Delivery {
        event,
        id,
        kind,
        value,
        committed,
        live,
    } = delivery;
    let newer = value.wrapping_add(1);
    let mut expected = value;
    for phase in 0..2_u8 {
        if phase == value % 2 {
            let scope = manager.session(
                key.clone(),
                EventRef::Message {
                    dedup_id: Uuid::new_v4(),
                },
                termination.clone(),
            );
            write_value(MockEventContext::new().with_session(scope.handle()), newer).await?;
            expected = newer;
        }
        if phase == 0 && live {
            let scope = manager.session(key.clone(), event, termination.clone());
            let session = scope.handle();
            if kind == 2 {
                session.set_reload_marker(MessageMarker::new(id));
            }
            let calls = replay(MockEventContext::new().with_session(session), dedup, value).await?;
            ensure!(
                calls == usize::from(!committed),
                "a committed source reached the handler again"
            );
            if !committed {
                expected = value;
            }
        }
    }
    let scope = manager.session(
        key.clone(),
        EventRef::Message {
            dedup_id: Uuid::new_v4(),
        },
        termination.clone(),
    );
    let context = MockEventContext::new().with_session(scope.handle());
    ensure!(context.state(Registered::new(cart()))?.get().await? == Some(json!(expected)));
    if kind != 1 {
        // Dedup expiry permits a new delivery while an older certificate can still
        // exist.
        dedup.expire(id).await;
        let scope = manager.session(
            key.clone(),
            EventRef::Message { dedup_id: id },
            termination.clone(),
        );
        let calls = replay(
            MockEventContext::new().with_session(scope.handle()),
            dedup,
            value.wrapping_add(2),
        )
        .await?;
        ensure!(calls == 1, "expiry did not permit a new delivery");
    }
    Ok(())
}

#[test]
fn prop_boundary_crash_exactly_once() {
    fn property(kind: u8, cut: u8, value: u8) -> Result<bool> {
        TEST_RUNTIME.block_on(run(kind, cut, value))
    }
    QuickCheck::new().quickcheck(property as fn(u8, u8, u8) -> Result<bool>);
}
