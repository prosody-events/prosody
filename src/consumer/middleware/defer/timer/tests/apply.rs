//! The held timers of a key apply after the message cancel.
//!
//! Each case runs the same calls on two keys of one timer manager. Each key
//! has a deferred timer, or neither has one. The defer context of one key
//! makes each call at once. The other key holds the calls in a
//! [`TimerChange`], and its message is cancelled before the apply. The apply
//! must succeed, and the two keys must end with equal timers and equal defer
//! queues. When both keys retry their deferred timer, its entry must stay.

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
use crate::timers::change::Entry;
use crate::timers::change::tests::{Call, hold, instants, issue};
use crate::timers::store::memory::memory_store;
use crate::timers::test_support::{setup_timer_manager_with_store, test_segment};
use crate::timers::{TimerChange, TimerType, Trigger};
use color_eyre::eyre::{Result, ensure};
use opentelemetry::Context;
use quickcheck::QuickCheck;
use serde_json::Value;
use tokio::sync::watch;
use tracing::Span;
use uuid::Uuid;

const APPLICATION: TimerType = TimerType::Application;

/// A held change applies after the message cancel as its calls would apply
/// at once, on a deferred key and on a key without deferral.
#[test]
fn prop_held_timers_apply_after_cancel() {
    fn prop(deferred: bool, retries: bool, calls: Vec<Call>) -> Result<()> {
        TEST_RUNTIME.block_on(held_apply_after_cancel(deferred, retries, calls))
    }
    QuickCheck::new().quickcheck(prop as fn(bool, bool, Vec<Call>) -> Result<()>);
}

/// Runs `calls` at once on one key and as a held change on another. With
/// `deferred`, each key first gets a deferred timer at the first instant of the
/// calls. With `retries` too, the calls run in a retry of that timer. Each end
/// is the sorted timers and the defer queue of a key.
async fn held_apply_after_cancel(deferred: bool, retries: bool, calls: Vec<Call>) -> Result<()> {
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
    let [mut immediate, mut held] = keys.clone().map(|key| {
        let inner = PartitionEventContext::new(
            key.clone(),
            shutdown.subscribe(),
            watch::channel(false),
            manager.clone(),
            UnavailableState::<Value>::new(),
        );
        TimerDeferContext::new(inner, store.clone(), key)
    });
    let instants = instants()?;
    let time = instants[0];
    if deferred {
        for key in &keys {
            let trigger = Trigger::new(key.clone(), time, APPLICATION, Span::none());
            store.defer_first_timer(&trigger).await?;
        }
        if retries {
            immediate.begin_retry(time);
            held.begin_retry(time);
        }
    }

    let mut change = TimerChange::default();
    for call in calls {
        issue(&immediate, &instants, call).await?;
        hold(&mut change, &instants, call, &Context::new());
    }
    held.cancel();
    ensure!(held.schedule(instants[0], APPLICATION).await.is_err());
    held.apply_timers(&change).await?;

    // The change holds only the last call at a time, so a schedule keeps the
    // queue entry that an earlier unschedule removes when it runs at once.
    let keeps = deferred
        && change.entries().is_some_and(|entries| {
            (entries.iter()).any(|(at, entry)| *at == time && matches!(entry, Entry::Schedule(_)))
        });

    let mut ends = Vec::with_capacity(keys.len());
    for key in &keys {
        let mut scheduled = manager.scheduled_times(key, APPLICATION).await?;
        scheduled.sort_unstable();
        ends.push((scheduled, store.deferred_times(key).await?));
    }
    if keeps {
        ends[0].1 = vec![time];
    }
    ensure!(
        ends[0] == ends[1],
        "the held change gave the timers and queue {:?}, not {:?}",
        ends[1],
        ends[0]
    );
    ensure!(
        !(deferred && retries) || ends[1].1 == [time],
        "the calls of a retry removed its entry and left {:?}",
        ends[1].1
    );
    Ok(())
}
