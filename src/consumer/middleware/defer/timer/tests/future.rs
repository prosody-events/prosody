//! V5 could leave a future timer at the head after a prior delivery.

use super::store::StoreOp;
use super::{FailableTimerStore, OutcomeHandler, TimerCapture, defer_handler};
use crate::Key;
use crate::consumer::event_context::{EventContext, PartitionEventContext};
use crate::consumer::middleware::defer::timer::context::{SCHEDULE_TIME, TimerDeferContext};
use crate::consumer::middleware::defer::timer::store::TimerDeferStore;
use crate::consumer::middleware::defer::timer::store::memory::MemoryTimerDeferStore;
use crate::consumer::middleware::tests::test_support::faults::{FaultKind, retry};
use crate::consumer::middleware::tests::test_support::{
    MockEventContext, RecordingTimer, recording_session,
};
use crate::consumer::partition::ShutdownPhase;
use crate::consumer::{DemandType, EventHandler};
use crate::error::{ClassifyError, ErrorCategory};
use crate::otel::SpanRelation;
use crate::state::manager::EventStateScope;
use crate::state::registry::CollectionDefRegistry;
use crate::state::session::sealed::StateLifecycle;
use crate::state::tests::support::{Hold, UnavailableState};
use crate::state::{EventRef, StateKey, TimerEventRef};
use crate::telemetry::Telemetry;
use crate::test_util::{init_global_test_tracing, sampled_remote_context};
use crate::timers::datetime::CompactDateTime;
use crate::timers::duration::CompactDuration;
use crate::timers::store::memory::memory_store;
use crate::timers::store::operations::TriggerOperations;
use crate::timers::store::{SegmentVersion, Slab, TriggerStore};
use crate::timers::test_support::{own_past_slabs, setup_timer_manager_with_store, test_segment};
use crate::timers::{TimerChange, TimerType, Trigger};
use color_eyre::eyre::{OptionExt, Result, bail};
use futures::{StreamExt, TryStreamExt, pin_mut};
use opentelemetry::Context;
use opentelemetry::trace::TraceContextExt;
use serde_json::Value;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::timeout;
use uuid::Uuid;

const APPLICATION: TimerType = TimerType::Application;
const RETRY: TimerType = TimerType::DeferredTimer;
const THIRTY_DAYS: CompactDuration = CompactDuration::new(30 * 24 * 60 * 60);

enum Index {
    Both,
    Key,
    Slab,
}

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

/// Repeat a future schedule at the head and behind it. A different
/// application timer lets the test dispatch both orders on every run.
#[tokio::test]
async fn a_repeated_future_schedule_delivers_once() -> Result<()> {
    for held in [false, true] {
        for order in [[RETRY, APPLICATION], [APPLICATION, RETRY]] {
            for behind in [false, true] {
                repeated_schedule(held, behind, order).await?;
            }
            repeat_after_due(held, order).await?;
        }
    }
    Ok(())
}

async fn repeated_schedule(held: bool, behind: bool, order: [TimerType; 2]) -> Result<()> {
    let key = Key::from("repeat");
    let [before, time, other] = [10_u32, 20, 30].map(CompactDateTime::from);
    let queue = MemoryTimerDeferStore::default();
    let original = Trigger::for_testing(key.clone(), time, APPLICATION);
    queue.defer_first_timer(&original).await?;
    if behind {
        queue
            .defer_additional_timer(&Trigger::for_testing(key.clone(), before, APPLICATION))
            .await?;
    }
    let context = MockEventContext::<Value>::new();
    context.clear_and_schedule(time, RETRY).await?;
    let store = FailableTimerStore::new(queue.clone(), TimerCapture::default());
    let fault = store.next_fault.clone();
    let wrapped = TimerDeferContext::new(context.clone(), store, key.clone());
    let repeat = async || {
        if held {
            let mut change = TimerChange::default();
            change.schedule(time, Context::new());
            wrapped.apply_timers(&change).await
        } else {
            wrapped.schedule(time, APPLICATION).await
        }
    };

    // Schedule before all three times. Dispatch after all three are due.
    if behind {
        fault.set(Some((StoreOp::HasTime, FaultKind::Transient)));
        let failed = SCHEDULE_TIME.scope(CompactDateTime::MIN, repeat()).await;
        assert!(
            matches!(failed, Err(error) if error.classify_error() == ErrorCategory::Transient),
            "the schedule ignored a failed probe"
        );
        assert_eq!(context.durable_scheduled(APPLICATION), []);
    }
    SCHEDULE_TIME.scope(CompactDateTime::MIN, repeat()).await?;
    if behind {
        queue.remove_deferred_timer(&key, before).await?;
    }
    let row = queue
        .get_next_deferred_timer(&key)
        .await?
        .ok_or_eyre("lost row")?;
    assert_eq!((row.trigger.time, row.trigger.tag), (time, original.tag));
    SCHEDULE_TIME
        .scope(CompactDateTime::MIN, wrapped.schedule(other, APPLICATION))
        .await?;
    assert_eq!(wrapped.scheduled(APPLICATION).await?, [time, other]);
    let applications = context.durable_scheduled(APPLICATION);

    // The application timer can join the queue before the retry fires.
    // In that order a second retry delivers the other timer.
    let calls = deliver(&context, queue, &key, order).await?;
    assert_eq!(calls, 2, "a repeated schedule changed the delivery count");
    assert_eq!(
        applications,
        [other],
        "the manager also owned the queued time"
    );
    assert_eq!(wrapped.scheduled(APPLICATION).await?, []);
    assert_eq!(context.durable_scheduled(RETRY), []);
    Ok(())
}

/// A message holds the key while the retry and the application timer
/// become due. A repeat must leave the application timer with one owner.
async fn repeat_after_due(held: bool, order: [TimerType; 2]) -> Result<()> {
    let key = Key::from("repeat-due");
    let mut segment = test_segment("repeat-due", 300_u32);
    segment.version = SegmentVersion::V6;
    let time = CompactDateTime::from(CompactDateTime::now()?.epoch_seconds() - 600);
    let first = CompactDateTime::from(time.epoch_seconds() - 20);
    let wake = CompactDateTime::from(time.epoch_seconds() - 10);
    let slab = Slab::from_time(segment.slab_size, time);
    for index in [Index::Both, Index::Key, Index::Slab] {
        let queue = MemoryTimerDeferStore::default();
        queue
            .defer_first_timer(&Trigger::for_testing(key.clone(), first, APPLICATION))
            .await?;
        let store = memory_store(segment.clone()).with_queue(queue.clone());
        store.insert_segment().await?;
        if !matches!(index, Index::Both) {
            store.insert_slab(slab.clone()).await?;
        }
        let original = Trigger::for_testing(key.clone(), time, APPLICATION);
        match index {
            Index::Both => store.set_slab_watermark(Some(slab.id())).await?,
            Index::Key => store.operations().upsert_key_trigger(original).await?,
            Index::Slab => {
                store
                    .operations()
                    .insert_slab_trigger(slab.clone(), original)
                    .await?;
            }
        }
        let (_stream, manager, shutdown) = setup_timer_manager_with_store(
            store.clone(),
            ShutdownPhase::default(),
            &Telemetry::new(),
        )
        .await?;
        let context = PartitionEventContext::new(
            key.clone(),
            shutdown.subscribe(),
            watch::channel(false),
            manager.clone(),
            UnavailableState::<Value>::new(),
        );
        let probe = Arc::new(Hold::default());
        let mut delayed = FailableTimerStore::new(queue.clone(), TimerCapture::default());
        delayed.probe = Some(probe.clone());
        let wrapped = TimerDeferContext::new(context, delayed, key.clone());
        if matches!(index, Index::Both) {
            // Delay the negative queue reply across the due time. A clone
            // of the same hook context then tries to schedule the same time.
            probe.arm(1);
            let early = SCHEDULE_TIME.scope(first, wrapped.schedule(time, APPLICATION));
            pin_mut!(early);
            tokio::select! {
                entered = timeout(Duration::from_secs(10), probe.entered()) => entered?,
                _ = &mut early => bail!("the schedule skipped the probe"),
            }

            let clone = wrapped.clone();
            let due = SCHEDULE_TIME.scope(time, clone.schedule(time, APPLICATION));
            pin_mut!(due);
            assert!(
                futures::poll!(due.as_mut()).is_pending(),
                "the repeat ran early"
            );
            // The actor answers any earlier ownership check before this list.
            assert_eq!(manager.scheduled_times(&key, APPLICATION).await?, []);
            probe.release();
            tokio::try_join!(biased; due, early)?;
            assert_eq!(manager.scheduled_times(&key, APPLICATION).await?, [time]);
        }
        if held {
            let mut change = TimerChange::default();
            change.schedule(time, Context::new());
            change.unschedule(first);
            wrapped.cancel();
            wrapped.apply_timers(&change).await?;
        } else {
            wrapped.schedule(time, APPLICATION).await?;
            wrapped.unschedule(first, APPLICATION).await?;
        }

        // Dispatch the durable slab entries and the retry in either order.
        let recorded = MockEventContext::<Value>::new();
        recorded.clear_and_schedule(wake, RETRY).await?;
        let entries = store
            .get_slab_triggers_all_types(slab.id())
            .try_collect::<Vec<_>>()
            .await?;
        for trigger in &entries {
            recorded.schedule(trigger.time, trigger.timer_type).await?;
        }
        let rows = queue.deferred_times(&key).await?;
        let calls = deliver(&recorded, queue, &key, order).await?;
        assert_eq!(
            calls, 1,
            "the repeat changed the delivery count after its due time"
        );
        assert!(rows.is_empty(), "the queue copied a managed timer");
        let [entry] = entries.as_slice() else {
            bail!("expected one slab entry, got {}", entries.len());
        };
        assert_eq!((entry.time, entry.timer_type), (time, APPLICATION));
        assert_eq!(
            manager.current_timer_tag(&key, time, APPLICATION).await?,
            Some(entry.tag)
        );
    }
    Ok(())
}

async fn deliver(
    context: &MockEventContext<Value>,
    queue: MemoryTimerDeferStore,
    key: &Key,
    order: [TimerType; 2],
) -> Result<usize> {
    let probe = OutcomeHandler::new();
    let handler = retry(defer_handler(probe.clone(), queue, "repeat".into(), 0)?)?;
    for kind in order.into_iter().chain([RETRY]) {
        for at in context.durable_scheduled(kind) {
            let source = Trigger::for_testing(key.clone(), at, kind);
            let (timer, committed, _) = RecordingTimer::new(source);
            EventHandler::on_timer(&handler, context.clone(), timer, DemandType::Normal).await;
            assert_eq!(committed.load(Ordering::SeqCst), 1);
            context.unschedule(at, kind).await?;
        }
    }
    Ok(probe.timer_calls().len())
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

    let mut segment = test_segment("earlier", 300_u32);
    segment.version = SegmentVersion::V6;
    let store = memory_store(segment).with_queue(queue.clone());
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
        assert_eq!(rows, []);
        assert_eq!(probe.timer_calls(), [key]);
    } else {
        let retry = manager.retry_slot(&key).await?.ok_or_eyre("lost retry")?;
        assert!(
            retry.trigger.time <= CompactDateTime::now()?,
            "the retry stayed in the future"
        );
        assert_eq!(probe.timer_calls(), [] as [Key; 0]);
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
        assert_eq!(manager.scheduled_times(&key, APPLICATION).await?, []);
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
