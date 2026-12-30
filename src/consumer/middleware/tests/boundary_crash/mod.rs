//! Admission and the duplicate filter preserve one committed handler effect.

use super::*;
use crate::consumer::middleware::deduplication::{
    DeduplicationHandler, DeduplicationStore, MemoryDeduplicationStore,
};
use crate::consumer::middleware::tests::test_support::{GatedGuard, cart};
use crate::consumer::partition::ShutdownPhase;
use crate::loader::{MemoryLoader, MessageLoader};
use crate::otel::SpanRelation;
use crate::state::backend::AdmissionChecks;
use crate::state::descriptor::Registered;
use crate::state::fjall::test_db::cold_marker_checks;
use crate::state::manager::{Admission, PartitionStateManager, test_manager};
use crate::state::memory::{MemoryCellStore, MemoryCells};
use crate::state::registry::{CollectionDef, CollectionDefRegistry};
use crate::state::session::sealed::MarkerIdentity;
use crate::state::session::{EventSession, MessageMarker, Reload, StageResult, TerminationWatch};
use crate::state::store::CellStore;
use crate::state::tests::support::{promote_fully, seed_commit_evidence, stage_one_attempt};
use crate::state::{
    CollectionId, CollectionRef, EventRef, StateKey, StateName, StateType, TimerEventRef,
};
use crate::telemetry::Telemetry;
use crate::test_util::TEST_RUNTIME;
use crate::timers::duration::CompactDuration;
use crate::timers::store::TriggerStore;
use crate::timers::store::memory::memory_store;
use crate::timers::test_support::{own_past_slabs, setup_timer_manager_with_store, test_segment};
use crate::timers::{PendingTimer, TimerManager, TimerRequest};
use color_eyre::eyre::{OptionExt, Result, ensure, eyre};
use futures::{Stream, StreamExt, pin_mut};
use quickcheck::QuickCheck;
use serde_json::{Value, json};
use std::future::Future;
use std::time::Duration;
use tokio::sync::watch::channel;
use tokio::time::timeout;
use uuid::Uuid;

mod admission;
mod rejection;

/// Replays a source at a selected durable cut, with a new event on either side.
/// A timer source fires, and its handler can replace it with a `next` timer.
/// The admission runs after a restart. The restart must load the source again
/// exactly when it did not commit, and it must load the `next` timer.
async fn run(kind: u8, cut: u8, value: u8, replaces: bool) -> Result<()> {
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
    let store = memory_store(test_segment("boundary-crash", 300_u32));
    let past = own_past_slabs(&store).await?;
    let telemetry = Telemetry::new();
    let start =
        || setup_timer_manager_with_store(store.clone(), ShutdownPhase::default(), &telemetry);
    let (stream, timers, shutdown) = start().await?;
    let id = Uuid::new_v4();
    let kind = kind % 3;
    let cut = cut % 6;
    let next = CompactDateTime::now()?.add_duration(CompactDuration::new(3_600))?;
    let trigger = Trigger::new(
        key.key.clone(),
        past,
        TimerType::Application,
        tracing::Span::current(),
    );
    let replaces = replaces && kind != 0;
    let event = if kind == 0 {
        EventRef::Message { dedup_id: id }
    } else {
        deliver(stream, &timers, &trigger, replaces.then_some(next)).await?
    };
    let (_cancel, cancel) = channel(false);
    let termination = TerminationWatch::new(shutdown.subscribe(), cancel);
    let scope = manager.session(key.key.clone(), event, termination.clone());
    let session = scope.handle();
    if kind == 2 {
        session.set_reload(Reload::Message(MessageMarker::new(id)));
    }
    let context = MockEventContext::new().with_session(session.clone());
    crash(&session, context, &cell, &collection, cut, value).await?;
    drop(session);
    drop(scope);
    let (_stream, timers, _assignment) = start().await?;
    let committed = cut >= 2;
    ensure!(
        manager
            .admit(key.key.clone(), &timers, &shutdown.subscribe())
            .await
            == Admission::Fresh
    );
    let scheduled = timers
        .scheduled_times(&key.key, TimerType::Application)
        .await?;
    let live = kind == 0 || !committed;
    let source = (kind != 0 && live).then_some(trigger.time);
    let expected: Vec<_> = source.into_iter().chain(replaces.then_some(next)).collect();
    ensure!(
        scheduled == expected,
        "the restart loaded {scheduled:?}, not {expected:?}"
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
    shutdown.advance(ShutdownPhase::Cancelling);
    Ok(())
}

/// Schedules and fires `trigger`. Its handler replaces it with a timer at
/// `next`, and then the delivery ends without a commit, as in a crash. Returns
/// the fired event.
async fn deliver<T: TriggerStore>(
    stream: impl Stream<Item = PendingTimer<T>>,
    timers: &TimerManager<T>,
    trigger: &Trigger,
    next: Option<CompactDateTime>,
) -> Result<EventRef> {
    timers.schedule_trigger(trigger.clone()).await?;
    pin_mut!(stream);
    let pending = timeout(Duration::from_secs(10), stream.next()).await?;
    let pending = pending.ok_or_eyre("the timer stream ended")?;
    let _firing = pending.fire().await.ok_or_eyre("the timer did not fire")?;
    if let Some(next) = next {
        let request = TimerRequest::new(
            trigger.key.clone(),
            next,
            trigger.timer_type,
            trigger.span(),
        );
        timers.clear_and_schedule(request).await?;
    }
    Ok(EventRef::Timer(TimerEventRef::new(
        trigger.timer_type,
        trigger.time,
        trigger.tag,
    )))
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
            let stage = stage_one_attempt(session).await?;
            if cut == 2 {
                seed_commit_evidence(cell, collection).await?;
            }
            if cut == 3 {
                let StageResult::Staged(staged) = stage else {
                    return Err(eyre!("the handler did not stage"));
                };
                promote_fully(staged).await?;
            }
        }
        4 => {
            let (guard, entered, _release, ..) = GatedGuard::new();
            let task = tokio::spawn(async move {
                let _ = end_attempt(&context, LaterIds::default()).await;
                settle(&handler, context, One(guard, Ok(0))).await;
            });
            entered.await?;
            task.abort();
            ensure!(task.await.is_err());
        }
        _ => {
            let (guard, committed, _) = RecordingGuard::new();
            let _ = end_attempt(&context, LaterIds::default()).await;
            settle(&handler, context, One(guard, Ok(0))).await;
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
    let _ = end_attempt(&context, LaterIds::default()).await;
    settle(&ProbeHandler::ok(0), context, One(guard, Ok(0))).await;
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
        let _ = end_attempt(&context, LaterIds::default()).await;
    }
    let (guard, ..) = RecordingGuard::new();
    settle(&filter, context, One(guard, result)).await;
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
                session.set_reload(Reload::Message(MessageMarker::new(id)));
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
        // Dedup expiry permits a new delivery while an older certificate can
        // still exist.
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
    fn property(kind: u8, cut: u8, value: u8, replaces: bool) -> Result<()> {
        TEST_RUNTIME.block_on(run(kind, cut, value, replaces))
    }
    QuickCheck::new().quickcheck(property as fn(u8, u8, u8, bool) -> Result<()>);
}
