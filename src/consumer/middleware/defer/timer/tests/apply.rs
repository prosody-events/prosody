//! The held timers of a key apply after the message cancel.
//!
//! Each case runs the same calls on two keys of one timer manager. Each key
//! has a deferred timer, or neither has one. The defer context of one key
//! makes each call at once. The other key holds the calls in a
//! [`TimerChange`], and its message is cancelled before the apply. The apply
//! must succeed, and the two keys must end with equal timers and equal defer
//! queues.

use super::TEST_RUNTIME;
use crate::Key;
use crate::consumer::event_context::{EventContext, PartitionEventContext};
use crate::consumer::middleware::defer::timer::context::TimerDeferContext;
use crate::consumer::middleware::defer::timer::store::TimerDeferStore;
use crate::consumer::middleware::defer::timer::store::memory::MemoryTimerDeferStore;
use crate::consumer::partition::ShutdownPhase;
use crate::otel::SpanRelation;
use crate::state::tests::support::UnavailableState;
use crate::telemetry::Telemetry;
use crate::timers::change::tests::{Call, TIMES, hold, instants};
use crate::timers::datetime::CompactDateTime;
use crate::timers::store::memory::memory_store;
use crate::timers::test_support::{setup_timer_manager_with_store, test_segment};
use crate::timers::{TimerChange, TimerType, Trigger};
use color_eyre::eyre::{Result, ensure};
use quickcheck::{QuickCheck, TestResult};
use serde_json::Value;
use tokio::sync::watch;
use tracing::Span;
use uuid::Uuid;

const APPLICATION: TimerType = TimerType::Application;

/// A held change applies after the message cancel as its calls would apply
/// at once, on a deferred key and on a key without deferral.
#[test]
fn prop_held_timers_apply_after_cancel() {
    fn prop(deferred: bool, calls: Vec<Call>) -> TestResult {
        match TEST_RUNTIME.block_on(held_apply_after_cancel(deferred, calls)) {
            Ok(()) => TestResult::passed(),
            Err(error) => TestResult::error(format!("{error:?}")),
        }
    }

    QuickCheck::new().quickcheck(prop as fn(bool, Vec<Call>) -> TestResult);
}

/// Runs `calls` at once on one key and as a held change on another. With
/// `deferred`, each key first gets a deferred timer. Each end is the sorted
/// timers and the defer queue of a key.
async fn held_apply_after_cancel(deferred: bool, calls: Vec<Call>) -> Result<()> {
    let telemetry = Telemetry::new();
    let timers = memory_store(test_segment("test-segment", 300_u32));
    let (_stream, manager, shutdown) =
        setup_timer_manager_with_store(timers, ShutdownPhase::default(), &telemetry).await?;
    let store = MemoryTimerDeferStore::new(SpanRelation::default());
    let id = Uuid::new_v4();
    let keys = [
        Key::from(format!("immediate-{id}")),
        Key::from(format!("held-{id}")),
    ];
    let [immediate, held] = keys.clone().map(|key| {
        let inner = PartitionEventContext::new(
            key.clone(),
            shutdown.subscribe(),
            watch::channel(false),
            manager.clone(),
            UnavailableState::<Value>::new(),
        );
        TimerDeferContext::new(inner, store.clone(), key)
    });
    if deferred {
        for key in &keys {
            let trigger = Trigger::new(
                key.clone(),
                CompactDateTime::from(1000_u32),
                APPLICATION,
                Span::none(),
            );
            store.defer_first_timer(&trigger).await?;
        }
    }

    let instants = instants()?;
    let mut change = TimerChange::default();
    for call in calls {
        write(&immediate, &instants, call).await?;
        hold(&mut change, &instants, call);
    }
    held.cancel();
    held.apply_timers(&change).await?;

    let mut ends = Vec::with_capacity(keys.len());
    for key in &keys {
        let mut scheduled = manager.scheduled_times(key, APPLICATION).await?;
        scheduled.sort_unstable();
        ends.push((scheduled, store.deferred_times(key).await?));
    }
    ensure!(
        ends[0] == ends[1],
        "the held change gave the timers and queue {:?}, not {:?}",
        ends[1],
        ends[0]
    );
    Ok(())
}

/// Makes `call` at once through `context`.
async fn write<C: EventContext>(
    context: &C,
    instants: &[CompactDateTime; TIMES],
    call: Call,
) -> Result<(), C::Error> {
    let instant = |index: u8| instants[usize::from(index)];
    match call {
        Call::Schedule(index) => context.schedule(instant(index), APPLICATION).await,
        Call::Unschedule(index) => context.unschedule(instant(index), APPLICATION).await,
        Call::Clear => context.clear_scheduled(APPLICATION).await,
        Call::Replace(index) => {
            context
                .clear_and_schedule(instant(index), APPLICATION)
                .await
        }
    }
}
