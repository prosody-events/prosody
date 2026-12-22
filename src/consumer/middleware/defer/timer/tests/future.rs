//! V6 could leave a future timer at the head after a prior delivery.

use super::{OutcomeHandler, defer_handler};
use crate::Key;
use crate::consumer::event_context::{EventContext, PartitionEventContext};
use crate::consumer::middleware::defer::timer::context::TimerDeferContext;
use crate::consumer::middleware::defer::timer::store::TimerDeferStore;
use crate::consumer::middleware::defer::timer::store::memory::MemoryTimerDeferStore;
use crate::consumer::middleware::tests::test_support::faults::retry;
use crate::consumer::middleware::tests::test_support::{
    MockEventContext, RecordingTimer, recording_session,
};
use crate::consumer::partition::ShutdownPhase;
use crate::consumer::{DemandType, EventHandler};
use crate::error::ErrorCategory;
use crate::otel::SpanRelation;
use crate::state::manager::EventStateScope;
use crate::state::registry::CollectionDefRegistry;
use crate::state::session::sealed::StateLifecycle;
use crate::state::tests::support::UnavailableState;
use crate::state::{EventRef, StateKey, TimerEventRef};
use crate::telemetry::Telemetry;
use crate::test_util::{init_global_test_tracing, sampled_remote_context};
use crate::timers::datetime::CompactDateTime;
use crate::timers::duration::CompactDuration;
use crate::timers::store::memory::memory_store;
use crate::timers::store::{SegmentVersion, TriggerStore};
use crate::timers::test_support::{own_past_slabs, setup_timer_manager_with_store, test_segment};
use crate::timers::{TimerChange, TimerType, Trigger};
use color_eyre::eyre::{OptionExt, Result};
use futures::{StreamExt, pin_mut};
use opentelemetry::Context;
use opentelemetry::trace::TraceContextExt;
use serde_json::Value;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::timeout;
use uuid::Uuid;

const APPLICATION: TimerType = TimerType::Application;
const RETRY: TimerType = TimerType::DeferredTimer;
const THIRTY_DAYS: CompactDuration = CompactDuration::new(30 * 24 * 60 * 60);

#[derive(Clone, Copy)]
enum Arrival {
    Fired,
    Direct,
    Held,
    RemoveHead,
    Clear,
}

#[tokio::test(start_paused = true)]
async fn a_future_queue_head_moves_only_the_retry() -> Result<()> {
    init_global_test_tracing()?;
    for cancel in [false, true] {
        let key = Key::from("future");
        let queue = MemoryTimerDeferStore::new(SpanRelation::Child);
        let due = CompactDateTime::now()?.add_duration(3600_u32.into())?;
        let trace = sampled_remote_context();
        let original = Trigger::restored(key.clone(), due, APPLICATION, -3, trace.clone());
        queue.defer_first_timer(&original).await?;
        queue.set_retry_count(&key, 3).await?;

        let mut segment = test_segment("future-head", 300_u32);
        segment.version = SegmentVersion::V6;
        let id = segment.id;
        let store = memory_store(segment).with_queue(queue.clone());
        let past = own_past_slabs(&store).await?;
        let (stream, manager, shutdown) =
            setup_timer_manager_with_store(store, ShutdownPhase::default(), &Telemetry::new())
                .await?;
        pin_mut!(stream);
        let slot = manager.replace_retry(&key, None, past, None).await?;
        let pending = timeout(Duration::from_secs(10), stream.next())
            .await?
            .ok_or_eyre("the scheduler stopped")?;
        let mut firing = pending.fire().await.ok_or_eyre("the retry was inactive")?;
        let fired = firing.trigger();
        let event = TimerEventRef::new(fired.timer_type, fired.time, fired.tag);
        assert_eq!((fired.time, fired.tag), (past, slot.trigger.tag));
        firing.set_retry(slot);

        let (session, ..) = recording_session(
            CollectionDefRegistry::default(),
            StateKey::new(id, key.clone()),
            EventRef::Timer(event),
        );
        let scope = EventStateScope::new(session);
        let context = PartitionEventContext::new(
            key.clone(),
            shutdown.subscribe(),
            watch::channel(false),
            manager.clone(),
            scope.handle(),
        );
        if cancel {
            context.cancel();
        }
        let probe = OutcomeHandler::new();
        let handler = defer_handler(probe.clone(), queue.clone(), "test".into(), 0)?;
        let handler = retry(handler)?;
        EventHandler::on_timer(&handler, context, firing, DemandType::Normal).await;
        assert!(probe.timer_calls().is_empty(), "a future timer ran early");
        assert_eq!(scope.handle().recovery_owns(), cancel, "wrong retry owner");
        scope.end().await;

        let current = manager.retry_slot(&key).await?.ok_or_eyre("lost retry")?;
        if cancel {
            assert_eq!(
                (current.trigger.time, current.trigger.tag),
                (past, event.tag)
            );
        } else {
            assert_eq!(current.trigger.time, due);
            assert_eq!(manager.scheduled_times(&key, RETRY).await?, [due]);
        }
        let row = queue
            .get_next_deferred_timer(&key)
            .await?
            .ok_or_eyre("lost future timer")?;
        assert_eq!(
            (row.trigger.time, row.trigger.tag, row.retry_count),
            (due, original.tag, 3)
        );
        assert_eq!(
            row.trigger.context().span().span_context().trace_id(),
            trace.span().span_context().trace_id()
        );
    }
    Ok(())
}

/// A retry in thirty days cannot cover a new row with seven days of retention.
#[tokio::test(start_paused = true)]
async fn a_due_arrival_advances_a_legacy_retry() -> Result<()> {
    for route in [
        Arrival::Fired,
        Arrival::Direct,
        Arrival::Held,
        Arrival::RemoveHead,
        Arrival::Clear,
    ] {
        earlier_arrival(route).await?;
    }
    Ok(())
}

async fn earlier_arrival(route: Arrival) -> Result<()> {
    let key = Key::from("earlier");
    let queue = MemoryTimerDeferStore::default();
    let future = CompactDateTime::now()?.add_duration(THIRTY_DAYS)?;
    let later = future.add_duration(60_u32.into())?;
    let legacy = Trigger::for_testing(key.clone(), future, APPLICATION);
    queue.defer_first_timer(&legacy).await?;
    queue
        .defer_additional_timer(&Trigger::for_testing(key.clone(), later, APPLICATION))
        .await?;
    queue.set_retry_count(&key, 3).await?;

    let store = memory_store(test_segment("earlier", 300_u32)).with_queue(queue.clone());
    let due = own_past_slabs(&store).await?;
    let (stream, manager, shutdown) =
        setup_timer_manager_with_store(store, ShutdownPhase::default(), &Telemetry::new()).await?;
    pin_mut!(stream);
    manager.replace_retry(&key, None, future, None).await?;
    let context = || {
        PartitionEventContext::new(
            key.clone(),
            shutdown.subscribe(),
            watch::channel(false),
            manager.clone(),
            UnavailableState::<Value>::new(),
        )
    };
    let wrapped = TimerDeferContext::new(context(), queue.clone(), key.clone());
    match route {
        Arrival::Fired => context().schedule(due, APPLICATION).await?,
        Arrival::Direct => wrapped.schedule(due, APPLICATION).await?,
        Arrival::Held | Arrival::RemoveHead | Arrival::Clear => {
            let mut change = TimerChange::default();
            if matches!(route, Arrival::RemoveHead) {
                change.unschedule(future);
            } else if matches!(route, Arrival::Clear) {
                change.clear();
            }
            change.schedule(due, Context::new());
            wrapped.cancel();
            wrapped.apply_timers(&change).await?;
        }
    }
    assert_eq!(
        manager.scheduled_times(&key, APPLICATION).await?,
        [due],
        "the earlier timer waited behind the future head"
    );
    let pending = timeout(Duration::from_secs(10), stream.next())
        .await?
        .ok_or_eyre("the scheduler stopped")?;
    let firing = pending
        .fire()
        .await
        .ok_or_eyre("the arrival was inactive")?;
    assert_eq!(firing.trigger().time, due);
    let probe = OutcomeHandler::new();
    let handler = defer_handler(probe.clone(), queue.clone(), "arrival".into(), 0)?;
    EventHandler::on_timer(&retry(handler)?, context(), firing, DemandType::Normal).await;
    let rows = queue.deferred_times(&key).await?;
    if matches!(route, Arrival::Clear) {
        assert!(rows.is_empty());
        assert_eq!(probe.timer_calls(), [key]);
    } else {
        let retry = manager.retry_slot(&key).await?.ok_or_eyre("lost retry")?;
        assert!(
            retry.trigger.time <= CompactDateTime::now()?,
            "the retry stayed in the future"
        );
        assert!(probe.timer_calls().is_empty());
        assert_eq!(queue.head(&key).await?, Some((due, 3)));
        if matches!(route, Arrival::RemoveHead) {
            assert_eq!(rows, [due, later]);
        } else {
            assert_eq!(rows, [due, future, later]);
        }

        // Once the head is due, the queue can accept another due timer
        // directly.
        let next = due.add_duration(1_u32.into())?;
        let direct = TimerDeferContext::new(context(), queue.clone(), key.clone());
        direct.schedule(next, APPLICATION).await?;
        assert!(queue.deferred_times(&key).await?.contains(&next));
        assert!(manager.scheduled_times(&key, APPLICATION).await?.is_empty());
    }
    Ok(())
}

/// A failed move cannot commit the application source or append an uncovered
/// row.
#[tokio::test(start_paused = true)]
async fn a_failed_advance_keeps_the_application_source() -> Result<()> {
    let key = Key::from("failed-advance");
    let queue = MemoryTimerDeferStore::default();
    let future = CompactDateTime::now()?.add_duration(THIRTY_DAYS)?;
    queue
        .defer_first_timer(&Trigger::for_testing(key.clone(), future, APPLICATION))
        .await?;
    let due = CompactDateTime::from(1000_u32);
    let source = Trigger::for_testing(key.clone(), due, APPLICATION);
    let (session, ..) = recording_session(
        CollectionDefRegistry::default(),
        StateKey::new(Uuid::new_v4(), key.clone()),
        EventRef::Timer(TimerEventRef::new(APPLICATION, due, source.tag)),
    );
    let scope = EventStateScope::new(session);
    let context = MockEventContext::new().with_session(scope.handle());
    context.clear_and_schedule(future, RETRY).await?;
    let context = context.with_timer_failures(1, ErrorCategory::Transient);
    let handler = defer_handler(OutcomeHandler::new(), queue.clone(), "arrival".into(), 0)?;
    let (timer, committed, aborted) = RecordingTimer::new(source);
    EventHandler::on_timer(&retry(handler)?, context.clone(), timer, DemandType::Normal).await;
    assert!(
        scope.handle().recovery_owns(),
        "a failed advance escaped recovery"
    );
    assert_eq!(committed.load(Ordering::SeqCst), 0);
    assert_eq!(aborted.load(Ordering::SeqCst), 1);
    assert_eq!(queue.deferred_times(&key).await?, [future]);
    assert_eq!(context.durable_scheduled(RETRY), [future]);
    scope.end().await;
    Ok(())
}
