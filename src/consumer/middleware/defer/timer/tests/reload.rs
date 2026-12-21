//! The timer calls of a reload leave the reloaded row to its completion.
//!
//! Each case runs the same calls on two keys with the same defer queue. The
//! first key runs them in the context of a reload of its queue head. The
//! second key loses its head first, and then runs them in a plain context.
//! Until the completion, the reloaded row keeps its tag. After the
//! completion, the two keys have the same timers.

use super::TEST_RUNTIME;
use crate::Key;
use crate::consumer::event_context::{EventContext, PartitionEventContext};
use crate::consumer::middleware::defer::timer::context::TimerDeferContext;
use crate::consumer::middleware::defer::timer::replacement::Replacement;
use crate::consumer::middleware::defer::timer::store::TimerDeferStore;
use crate::consumer::middleware::defer::timer::store::memory::MemoryTimerDeferStore;
use crate::consumer::partition::ShutdownPhase;
use crate::otel::SpanRelation;
use crate::state::tests::support::UnavailableState;
use crate::telemetry::Telemetry;
use crate::timers::change::tests::{Call, hold, instants, issue};
use crate::timers::datetime::CompactDateTime;
use crate::timers::store::TriggerStore;
use crate::timers::store::memory::memory_store;
use crate::timers::test_support::{setup_timer_manager_with_store, test_segment};
use crate::timers::{TimerChange, TimerManager, TimerType, Trigger};
use color_eyre::eyre::{OptionExt, Result, ensure};
use opentelemetry::Context;
use quickcheck::QuickCheck;
use serde_json::Value;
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
/// it exists. Bit `i` of `queued` adds a row at the instant `i + 1`. Each
/// flush of `flushes` is one held change, as at a checkpoint. With `held`
/// false, each call writes at once.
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
    let store = MemoryTimerDeferStore::new(SpanRelation::default());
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

    let instants = instants()?;
    let first = instants[0];
    for key in &keys {
        store
            .defer_first_timer(&Trigger::new(key.clone(), first, APPLICATION, Span::none()))
            .await?;
        for (bit, time) in instants[1..].iter().enumerate() {
            if queued & (1 << bit) != 0 {
                let trigger = Trigger::new(key.clone(), *time, APPLICATION, Span::none());
                store.defer_additional_timer(&trigger).await?;
            }
        }
    }
    let tag = row(&store, &keys[0]).await?.tag;
    store.complete_retry_success(&keys[1], first).await?;

    let replacement = Arc::new(Replacement::new(first));
    let reload = TimerDeferContext::reloading(
        reloaded.clone(),
        store.clone(),
        keys[0].clone(),
        replacement.clone(),
    );
    let after = TimerDeferContext::new(plain, store.clone(), keys[1].clone());
    for (flush, calls) in flushes.into_iter().enumerate() {
        if held {
            let mut change = TimerChange::default();
            for call in calls {
                hold(&mut change, &instants, call, &Context::new());
            }
            reload.apply_timers(&change).await?;
            after.apply_timers(&change).await?;
        } else {
            for call in calls {
                issue(&reload, &instants, call).await?;
                issue(&after, &instants, call).await?;
            }
        }

        let kept = row(&store, &keys[0]).await?;
        ensure!(
            (kept.time, kept.tag) == (first, tag),
            "flush {flush}: the reloaded row became ({}, {}), not ({first}, {tag})",
            kept.time,
            kept.tag
        );
    }

    store.complete_retry_success(&keys[0], first).await?;
    replacement.apply(&reloaded, &store, &keys[0]).await?;
    let ends = [
        timers_of(&manager, &store, &keys[0]).await?,
        timers_of(&manager, &store, &keys[1]).await?,
    ];
    ensure!(
        ends[0] == ends[1],
        "the completed reload left the timers {:?}, not {:?}",
        ends[0],
        ends[1]
    );
    Ok(())
}

/// The queue head of `key`.
async fn row(store: &MemoryTimerDeferStore, key: &Key) -> Result<Trigger> {
    let (trigger, _) = store
        .get_next_deferred_timer(key)
        .await?
        .ok_or_eyre("the queue lost its reloaded row")?;
    Ok(trigger)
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
    times.dedup();
    Ok(times)
}
