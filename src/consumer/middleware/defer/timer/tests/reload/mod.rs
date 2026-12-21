//! The timer calls of a reload leave the reloaded row to its completion.
//!
//! Each case runs the same calls on two keys with the same defer queue. The
//! first key runs them in the context of a reload of its queue head. The
//! second key loses its head first, and then runs them in a plain context.
//! Until the completion, the reloaded row keeps its tag. After the
//! completion, the two keys have the same timers.

mod recovery;

use super::{TEST_RUNTIME, defer_handler};
use crate::Key;
use crate::consumer::DemandType;
use crate::consumer::event_context::{EventContext, PartitionEventContext};
use crate::consumer::message::ConsumerMessage;
use crate::consumer::middleware::FallibleHandler;
use crate::consumer::middleware::defer::timer::context::TimerDeferContext;
use crate::consumer::middleware::defer::timer::replacement::Replacement;
use crate::consumer::middleware::defer::timer::store::memory::MemoryTimerDeferStore;
use crate::consumer::middleware::defer::timer::store::{Successor, TimerDeferStore};
use crate::consumer::middleware::providers::LeafHandler;
use crate::consumer::middleware::tests::test_support::{
    MockEventContext, RecordingSession, ScriptedHandler, TestError, recording_session,
};
use crate::consumer::partition::ShutdownPhase;
use crate::error::{ClassifyError, ErrorCategory};
use crate::record::timer_source;
use crate::state::manager::EventStateScope;
use crate::state::registry::CollectionDefRegistry;
use crate::state::tests::support::UnavailableState;
use crate::state::{EventRef, StateKey, TimerEventRef};
use crate::telemetry::Telemetry;
use crate::timers::change::Flush;
use crate::timers::change::tests::{Call, TIMES, hold, instants, issue};
use crate::timers::datetime::CompactDateTime;
use crate::timers::duration::CompactDuration;
use crate::timers::store::TriggerStore;
use crate::timers::store::memory::memory_store;
use crate::timers::test_support::{setup_timer_manager_with_store, test_segment};
use crate::timers::{TimerChange, TimerManager, TimerType, Trigger};
use color_eyre::eyre::{OptionExt, Result, ensure};
use opentelemetry::Context;
use quickcheck::QuickCheck;
use serde_json::Value;
use std::future::ready;
use std::sync::Arc;
use tokio::sync::watch;
use tracing::Span;
use uuid::Uuid;

const APPLICATION: TimerType = TimerType::Application;

/// The most flushes of one case. The calls use four times, so short traces
/// reach each order of the calls.
const FLUSHES: usize = 3;

/// The most calls in one flush.
const CALLS: usize = 6;

/// A reload keeps its row with its tag until the completion. Then its calls
/// leave the timers that they leave after the removal of that row.
///
/// The reloaded row is at the first instant, so it is the queue head while
/// it exists. Bit `i` of `queued` adds a row `i + 1` seconds later. Each
/// held change except the last one is a commit. The plain key always
/// applies each call immediately.
#[test]
fn prop_a_reload_leaves_its_row_to_its_completion() {
    fn prop(queued: u8, held: bool, mut flushes: Vec<Vec<Call>>) -> Result<()> {
        flushes.truncate(FLUSHES);
        for calls in &mut flushes {
            calls.truncate(CALLS);
        }
        TEST_RUNTIME.block_on(reload_leaves_its_row(queued, held, flushes))
    }
    QuickCheck::new().quickcheck(prop as fn(u8, bool, Vec<Vec<Call>>) -> Result<()>);
}

async fn reload_leaves_its_row(queued: u8, held: bool, flushes: Vec<Vec<Call>>) -> Result<()> {
    let telemetry = Telemetry::new();
    let timers = memory_store(test_segment("test-segment", 300_u32));
    let (_stream, manager, shutdown) =
        setup_timer_manager_with_store(timers, ShutdownPhase::default(), &telemetry).await?;
    let id = Uuid::new_v4();
    let keys = [
        Key::from(format!("reloaded-{id}")),
        Key::from(format!("plain-{id}")),
    ];
    let [reloaded, plain] = keys.clone().map(|key| {
        PartitionEventContext::new(
            key,
            shutdown.subscribe(),
            watch::channel(false),
            manager.clone(),
            UnavailableState::<Value>::new(),
        )
    });

    let mut instants = instants()?;
    let first = CompactDateTime::from(1000_u32);
    instants[0] = first;
    let (store, tag) = seed(&keys, first, queued).await?;
    let next_tag = tag.wrapping_add(1);
    let replacement = Arc::new(Replacement::new(
        first,
        tag,
        CompactDuration::new(30),
        Successor::Empty,
    ));
    let reload =
        TimerDeferContext::reloading(reloaded, store.clone(), keys[0].clone(), replacement);
    let after = TimerDeferContext::new(plain, store.clone(), keys[1].clone());
    ensure!(
        !reload.scheduled(APPLICATION).await?.contains(&first),
        "scheduled showed the active delivery"
    );
    let mut waiting = None;
    let mut cleared = false;
    let count = flushes.len();
    for (flush, calls) in flushes.into_iter().enumerate() {
        cleared |= calls
            .iter()
            .any(|call| matches!(call, Call::Clear | Call::Replace(_)));
        let tentative = held && flush + 1 == count;
        let mut change = TimerChange::default();
        for call in calls {
            issue(&after, &instants, call).await?;
            if held {
                hold(&mut change, &instants, call, &Context::new());
            } else {
                issue(&reload, &instants, call).await?;
            }
        }
        if held {
            if tentative {
                change.1 = Flush::Final;
            }
            reload.apply_timers(&change).await?;
        }

        if cleared {
            ensure!(
                store.deferred_times(&keys[0]).await? == [first],
                "a clear left another time eligible for an early retry"
            );
        }
        let (kept, successor) = row(&store, &keys[0]).await?;
        ensure!(kept == tag, "flush {flush} changed the active tag");
        let expected = after.scheduled(APPLICATION).await?;
        ensure!(
            reload.scheduled(APPLICATION).await? == expected,
            "wrong scheduled times after flush {flush}"
        );

        let scheduled = expected.contains(&first).then_some(next_tag);
        let committed = if tentative { waiting } else { scheduled };
        ensure!(
            matches_request(&successor, committed, scheduled),
            "wrong successor state or tag after flush {flush}"
        );
        waiting = scheduled;
        ensure!(
            manager
                .current_timer_tag(&keys[0], first, APPLICATION)
                .await?
                .is_none(),
            "the timer manager also holds the successor"
        );
    }

    let active = TimerEventRef::new(APPLICATION, first, tag);
    complete(&manager, &store, &keys, id, active, waiting).await
}

/// A commit takes effect immediately. A tentative change keeps both outcomes.
fn matches_request(next: &Successor, committed: Option<i32>, scheduled: Option<i32>) -> bool {
    let outcomes = match next {
        Successor::Empty => (None, None),
        Successor::Waiting(next, _) => (Some(next.tag), Some(next.tag)),
        Successor::Adding(next, _) => (None, Some(next.tag)),
        Successor::Cancelling(next, _) => (Some(next.tag), None),
    };
    outcomes == (committed, scheduled)
}

/// Give both keys the same queue. Complete the first delivery on the plain key.
async fn seed(
    keys: &[Key; 2],
    first: CompactDateTime,
    queued: u8,
) -> Result<(MemoryTimerDeferStore, i32)> {
    let store = MemoryTimerDeferStore::default();
    for key in keys {
        store
            .defer_first_timer(&Trigger::new(key.clone(), first, APPLICATION, Span::none()))
            .await?;
        for bit in 0..TIMES - 1 {
            if queued & (1 << bit) != 0 {
                let time = first.add_duration(CompactDuration::new(bit as u32 + 1))?;
                let trigger = Trigger::new(key.clone(), time, APPLICATION, Span::none());
                store.defer_additional_timer(&trigger).await?;
            }
        }
    }
    let tag = row(&store, &keys[0]).await?.0;
    let other = row(&store, &keys[1]).await?.0;
    store.complete_retry_success(&keys[1], first, other).await?;
    Ok((store, tag))
}

/// Repeat completion with the original tag. Only the successor can run now.
async fn complete<T: TriggerStore>(
    manager: &TimerManager<T>,
    store: &MemoryTimerDeferStore,
    keys: &[Key; 2],
    id: Uuid,
    active: TimerEventRef,
    expected: Option<i32>,
) -> Result<()> {
    let TimerEventRef {
        time: first, tag, ..
    } = active;
    store.complete_retry_success(&keys[0], first, tag).await?;
    store.complete_retry_success(&keys[0], first, tag).await?;
    let actual = store
        .get_next_deferred_timer(&keys[0])
        .await?
        .filter(|(timer, ..)| timer.time == first)
        .map(|(timer, ..)| timer.tag);
    ensure!(
        actual == expected,
        "a stale completion changed the successor"
    );
    let ends = [
        timers_of(manager, store, &keys[0]).await?,
        timers_of(manager, store, &keys[1]).await?,
    ];
    ensure!(
        ends[0] == ends[1],
        "the completed reload left the timers {:?}, not {:?}",
        ends[0],
        ends[1]
    );
    if let Some(tag) = expected {
        let key = keys[0].clone();
        let inner = ScriptedHandler::success();
        let handler = defer_handler(inner.clone(), store.clone(), "reload".into(), 0)?;
        let (scope, retry) = dispatch(&key, id, first);
        let context = MockEventContext::new().with_session(scope.handle());
        let result = handler
            .on_timer(context.clone(), retry, DemandType::Normal)
            .await?;
        handler.after_commit(context, Ok(result)).await;
        scope.end().await;
        let event = TimerEventRef::new(APPLICATION, first, tag);
        ensure!(
            inner.send_sources() == [timer_source(id, &key, event)],
            "wrong successor delivery"
        );
        ensure!(
            !store.deferred_times(&key).await?.contains(&first),
            "the successor can fire twice"
        );
    }
    Ok(())
}

/// The eligible tag and the successor of the queue head.
async fn row(store: &MemoryTimerDeferStore, key: &Key) -> Result<(i32, Successor)> {
    let (trigger, _, next) = store
        .get_next_deferred_timer(key)
        .await?
        .ok_or_eyre("missing row")?;
    Ok((trigger.tag, next))
}

/// The sorted application timers of `key` in the timer manager and in the
/// defer queue.
async fn timers_of<T>(
    manager: &TimerManager<T>,
    store: &MemoryTimerDeferStore,
    key: &Key,
) -> Result<Vec<CompactDateTime>>
where
    T: TriggerStore,
{
    let mut times = manager.scheduled_times(key, APPLICATION).await?;
    times.extend(store.deferred_times(key).await?);
    times.sort_unstable();
    Ok(times)
}

pub(super) fn dispatch(
    key: &Key,
    id: Uuid,
    time: CompactDateTime,
) -> (EventStateScope<RecordingSession>, Trigger) {
    let retry = Trigger::new(key.clone(), time, TimerType::DeferredTimer, Span::none());
    let event = TimerEventRef::new(retry.timer_type, retry.time, retry.tag);
    let (session, ..) = recording_session(
        CollectionDefRegistry::default(),
        StateKey::new(id, key.clone()),
        EventRef::Timer(event),
    );
    (EventStateScope::new(session), retry)
}

/// The second commit repeats the schedule. The failed call cannot cancel it.
#[derive(Clone)]
struct Reject {
    store: MemoryTimerDeferStore,
}

impl FallibleHandler for Reject {
    type Error = TestError;
    type Output = ();
    type Payload = Value;

    fn on_message<C: EventContext<Payload = Value>>(
        &self,
        _: C,
        _: ConsumerMessage<Value>,
        _: DemandType,
    ) -> impl Future<Output = Result<(), TestError>> {
        ready(Ok(()))
    }

    fn on_excise<C: EventContext<Payload = Value>>(
        &self,
        _: C,
        _: ConsumerMessage<()>,
        _: DemandType,
    ) -> impl Future<Output = Result<(), TestError>> {
        ready(Ok(()))
    }

    async fn on_timer<C: EventContext<Payload = Value>>(
        &self,
        context: C,
        trigger: Trigger,
        _: DemandType,
    ) -> Result<(), TestError> {
        let mut committed = None;
        for _ in 0_u8..2 {
            assert!(context.schedule(trigger.time, APPLICATION).await.is_ok());
            assert!(context.commit().await.is_ok());
            let Ok((tag, Successor::Waiting(next, _))) = row(&self.store, &trigger.key).await
            else {
                return Err(TestError(ErrorCategory::Terminal));
            };
            assert_eq!(tag, trigger.tag);
            assert_ne!(tag, next.tag);
            assert_eq!(*committed.get_or_insert(next.tag), next.tag);
            assert_eq!(
                context
                    .scheduled(APPLICATION)
                    .await
                    .map_err(|_| TestError(ErrorCategory::Terminal))?,
                [trigger.time]
            );
        }
        assert!(context.unschedule(trigger.time, APPLICATION).await.is_ok());
        Err(TestError(ErrorCategory::Permanent))
    }

    async fn after_commit<C: EventContext<Payload = Value>>(
        &self,
        context: C,
        result: Result<(), TestError>,
    ) {
        assert!(result.is_err());
        assert!(
            context
                .unschedule(CompactDateTime::from(3_u32), APPLICATION)
                .await
                .is_ok()
        );
    }

    async fn after_abort<C: EventContext<Payload = Value>>(
        &self,
        context: C,
        _: Result<(), TestError>,
    ) {
        assert!(
            context.scheduled(APPLICATION).await.is_err(),
            "the hook read the queue before recovery"
        );
        assert!(
            context.clear_scheduled(APPLICATION).await.is_err(),
            "the hook cleared the queue before recovery"
        );
    }

    async fn shutdown(self) {}
}

#[tokio::test]
async fn a_permanent_failure_keeps_the_committed_successor() -> Result<()> {
    let key = Key::from("permanent");
    let first = CompactDateTime::from(3_u32);
    let active = Trigger::new(key.clone(), first, APPLICATION, Span::none());
    let store = MemoryTimerDeferStore::default();
    store.defer_first_timer(&active).await?;
    let inner = LeafHandler::new(Reject {
        store: store.clone(),
    });
    let handler = defer_handler(inner, store.clone(), "reload".into(), 0)?;
    let (scope, retry) = dispatch(&key, Uuid::new_v4(), first);
    let context = MockEventContext::new().with_session(scope.handle());
    let result = handler
        .on_timer(context.clone(), retry, DemandType::Normal)
        .await;
    ensure!(
        matches!(&result, Err(error) if error.classify_error() == ErrorCategory::Permanent),
        "the handler did not reject the call"
    );
    ensure!(
        context.durable_scheduled(TimerType::DeferredTimer).len() == 1,
        "missing covering retry"
    );
    let (tag, successor) = row(&store, &key).await?;
    ensure!(
        tag == active.tag.wrapping_add(1) && matches!(successor, Successor::Empty),
        "the failed cancellation removed the committed timer"
    );
    handler.after_commit(context, result).await;
    ensure!(
        store.deferred_times(&key).await?.is_empty(),
        "the hook could not cancel the committed successor"
    );
    scope.end().await;
    Ok(())
}
