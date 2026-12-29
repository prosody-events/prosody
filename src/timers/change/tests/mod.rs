//! A held timer change against the same calls written immediately.
//!
//! Each case runs the same calls on three keys of one manager. One key writes
//! each call immediately. The other two hold the calls of an attempt in a
//! [`TimerChange`]. At the end of the attempt, one applies the change to the
//! store, and one applies it through the calls of a context.
//!
//! After each call, the read through the change must equal the timers of the
//! first key. After each attempt, the three keys must have equal timers. A
//! second application of the change must change nothing.
//!
//! During each application, the timer events must show all timers from before
//! or all timers from after. So a crash between two writes loses none. A
//! `clear_and_schedule` deletes before the other schedules of its change write,
//! so it is the one exception.
//!
//! In some cases, a delivery of each key runs through all attempts. Then each
//! key must keep the slab row of the firing time until the delivery commits.
//! The key rows of the firing time can differ until then. Every other time has
//! a slab row exactly when it has a key row, and after the commits the firing
//! time does too. The three keys must store equal key rows.

use super::{APPLICATION, Change, TimerChange, apply, apply_by_calls, request};
use crate::Key;
use crate::consumer::Uncommitted;
use crate::consumer::event_context::{EventContext, PartitionEventContext};
use crate::consumer::partition::ShutdownPhase;
use crate::state::tests::support::UnavailableState;
use crate::telemetry::Telemetry;
use crate::telemetry::event::{Data, TelemetryEvent, TimerEventType};
use crate::test_util::TEST_RUNTIME;
use crate::timers::datetime::CompactDateTime;
use crate::timers::duration::CompactDuration;
use crate::timers::slab::Slab;
use crate::timers::store::TriggerStore;
use crate::timers::store::memory::memory_store;
use crate::timers::test_support::{own_past_slabs, setup_timer_manager_with_store, test_segment};
use crate::timers::{FiringTimer, PendingTimer, TimerManager};
use color_eyre::eyre::{OptionExt, Result, WrapErr, bail, ensure, eyre};
use futures::{Stream, StreamExt, TryStreamExt, pin_mut};
use opentelemetry::Context;
use quickcheck::{Arbitrary, Gen, QuickCheck};
use serde_json::Value;
use std::collections::BTreeSet;
use std::time::Duration;
use tokio::sync::broadcast::Receiver;
use tokio::sync::broadcast::error::TryRecvError;
use tokio::sync::watch;
use tokio::time::timeout;
use tracing::Span;
use uuid::Uuid;

mod merge;

/// The number of distinct times that the calls use.
pub(crate) const TIMES: usize = 4;

/// The longest wait for a due timer.
const DUE: Duration = Duration::from_secs(10);

/// One application timer call of a handler. The index names the time.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Call {
    Schedule(u8),
    Unschedule(u8),
    Clear,
    Replace(u8),
}

/// The timer calls of each attempt, in order. With `firing`, the first time
/// is past, and its delivery runs on each key through all attempts. Half of
/// those cases end with a replace and one more schedule before the commit. That
/// schedule often writes the firing time again.
#[derive(Clone, Debug)]
pub(crate) struct Attempts {
    firing: bool,
    calls: Vec<Vec<Call>>,
}

impl Arbitrary for Call {
    fn arbitrary(g: &mut Gen) -> Self {
        let time = u8::arbitrary(g) % TIMES as u8;
        match u8::arbitrary(g) % 7 {
            0 | 1 => Self::Schedule(time),
            2 | 3 => Self::Unschedule(time),
            4 => Self::Clear,
            _ => Self::Replace(time),
        }
    }
}

impl Arbitrary for Attempts {
    fn arbitrary(g: &mut Gen) -> Self {
        let attempts = 1 + usize::arbitrary(g) % 4;
        let mut calls: Vec<Vec<_>> = (0..attempts)
            .map(|_| {
                let calls = usize::arbitrary(g) % 7;
                (0..calls).map(|_| Call::arbitrary(g)).collect()
            })
            .collect();
        let firing = bool::arbitrary(g);
        if firing && bool::arbitrary(g) {
            let second = if bool::arbitrary(g) { 0 } else { 2 };
            calls.push(vec![Call::Replace(1), Call::Schedule(second)]);
        }
        Self { firing, calls }
    }

    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        let shrunk = (self.firing, self.calls.clone()).shrink();
        Box::new(shrunk.map(|(firing, calls)| Self { firing, calls }))
    }
}

/// Runs `attempts` on three fresh keys of `manager`, and checks that the
/// held keys read and end as the key that writes at once. `store` is the
/// manager's store, and `stream` gives its due timers. [`own_past_slabs`]
/// prepared the store and returned `past`. The replayed key's context
/// watches `shutdown`. `events` gets the manager's telemetry.
///
/// # Errors
///
/// Returns an error when a timer operation fails or the keys differ.
pub(crate) async fn held_matches_immediate<T, S>(
    manager: &TimerManager<T>,
    store: &T,
    stream: S,
    past: CompactDateTime,
    shutdown: watch::Receiver<ShutdownPhase>,
    mut events: Receiver<TelemetryEvent>,
    attempts: Attempts,
) -> Result<()>
where
    T: TriggerStore,
    S: Stream<Item = PendingTimer<T>>,
{
    let mut instants = instants()?;
    let id = Uuid::new_v4();
    let immediate = Key::from(format!("immediate-{id}"));
    let held = Key::from(format!("held-{id}"));
    let replayed = Key::from(format!("replayed-{id}"));
    let keys = [&immediate, &held, &replayed];
    pin_mut!(stream);
    let (firing, deliveries) = if attempts.firing {
        instants[0] = past;
        let deliveries = deliver(manager, stream.as_mut(), keys, past).await?;
        (Some(past), deliveries)
    } else {
        (None, Vec::new())
    };
    let context = PartitionEventContext::new(
        replayed.clone(),
        shutdown,
        watch::channel(false),
        manager.clone(),
        UnavailableState::<Value>::new(),
    );

    for calls in attempts.calls {
        let mut change = TimerChange::default();
        for call in calls {
            write(manager, &immediate, &instants, call).await?;
            hold(&mut change, &instants, call, &Context::new());
            let expected = scheduled(manager, &immediate).await?;
            let mut read = manager.scheduled_times(&held, APPLICATION).await?;
            change.read(&mut read);
            ensure!(
                read == expected,
                "after {call:?}, the held read {read:?} is not {expected:?}"
            );
        }
        let expected = scheduled(manager, &immediate).await?;

        for repeat in 0..2_u8 {
            let before = scheduled(manager, &held).await?;
            apply(manager, &held, &change).await?;
            let applied = scheduled(manager, &held).await?;
            ensure!(
                applied == expected,
                "apply {repeat} gave {applied:?}, not {expected:?}"
            );
            kept_throughout(&change, &held, &before, &applied, firing, &mut events)?;
        }
        apply_by_calls(&context, &change).await?;
        let read = scheduled(manager, &replayed).await?;
        ensure!(
            read == expected,
            "the calls gave {read:?}, not {expected:?}"
        );
        equal_rows(store, keys, &instants, firing)
            .await
            .wrap_err_with(|| format!("after {change:?}"))?;
    }

    let expected = scheduled(manager, &immediate).await?;
    for delivery in deliveries {
        delivery.commit().await;
    }
    equal_rows(store, keys, &instants, None)
        .await
        .wrap_err("after the commits")?;
    let mut rows: Vec<_> = (store.get_key_times(APPLICATION, &immediate))
        .try_collect()
        .await?;
    rows.sort_unstable();
    ensure!(
        rows == expected,
        "the commits left {rows:?}, not {expected:?}"
    );
    Ok(())
}

/// Checks that each of `keys` stores equal key rows, except at the `firing`
/// time, and a slab row for each key row and for the `firing` time.
async fn equal_rows<T: TriggerStore>(
    store: &T,
    keys: [&Key; 3],
    instants: &[CompactDateTime; TIMES],
    firing: Option<CompactDateTime>,
) -> Result<()> {
    let mut expected = None;
    for key in keys {
        let mut rows: BTreeSet<_> = store.get_key_times(APPLICATION, key).try_collect().await?;
        rows.extend(firing);
        let mut slabs = BTreeSet::new();
        for &time in instants {
            let slab = Slab::from_time(store.slab_size(), time);
            let triggers = store.get_slab_triggers_all_types(slab.id());
            let triggers: Vec<_> = triggers.try_collect().await?;
            slabs.extend(
                (triggers.iter())
                    .filter(|trigger| trigger.key == *key)
                    .map(|trigger| trigger.time),
            );
        }
        ensure!(
            slabs == rows,
            "{key} has slab rows at {slabs:?}, not at {rows:?}"
        );
        let expected = expected.get_or_insert_with(|| rows.clone());
        ensure!(rows == *expected, "{key} stores {rows:?}, not {expected:?}");
    }
    Ok(())
}

/// Schedules a timer at the past `time` on each of `keys`, and starts each
/// delivery.
async fn deliver<T, S>(
    manager: &TimerManager<T>,
    mut stream: S,
    keys: [&Key; 3],
    time: CompactDateTime,
) -> Result<Vec<FiringTimer<T>>>
where
    T: TriggerStore,
    S: Stream<Item = PendingTimer<T>> + Unpin,
{
    for key in keys {
        manager
            .schedule(request(key, time, Span::none(), &Context::new()))
            .await?;
    }
    let mut deliveries = Vec::with_capacity(keys.len());
    for _ in keys {
        let pending = timeout(DUE, stream.next())
            .await?
            .ok_or_eyre("the timer stream ended")?;
        deliveries.push(
            pending
                .fire()
                .await
                .ok_or_eyre("a due timer did not fire")?,
        );
    }
    Ok(deliveries)
}

/// Checks that the timers of `key` hold all of `before` or all of `after` at
/// each timer event that the apply caused. So the apply writes new rows before
/// it deletes old ones, and a crash between two writes loses no timer. A
/// `clear_and_schedule` deletes the old timers before the other schedules
/// write theirs. So only the timers in both `before` and `after` must stay,
/// except its other schedules. The check skips the `firing` time, because its
/// slab row stays while its delivery runs, and a schedule of it causes no
/// event.
fn kept_throughout(
    change: &TimerChange,
    key: &Key,
    before: &[CompactDateTime],
    after: &[CompactDateTime],
    firing: Option<CompactDateTime>,
    events: &mut Receiver<TelemetryEvent>,
) -> Result<()> {
    let mut present = before.to_vec();
    loop {
        let event = match events.try_recv() {
            Ok(event) => event,
            Err(TryRecvError::Empty) => return Ok(()),
            Err(error) => bail!("the telemetry receiver failed: {error}"),
        };
        let Data::Timer(timer) = &*event.data else {
            continue;
        };
        if timer.key != *key {
            continue;
        }
        match timer.event_type {
            TimerEventType::Scheduled => present.push(timer.scheduled_time),
            TimerEventType::Cancelled => present.retain(|time| *time != timer.scheduled_time),
            _ => continue,
        }
        let holds = |times: &[CompactDateTime]| {
            times
                .iter()
                .all(|time| Some(*time) == firing || present.contains(time))
        };
        let kept = match &change.0 {
            Change::ClearAndSchedule { others, .. } => before
                .iter()
                .filter(|time| {
                    after.contains(time) && others.iter().all(|(other, _)| other != *time)
                })
                .all(|time| present.contains(time)),
            Change::NoClear(_) | Change::ClearScheduled(_) => holds(before) || holds(after),
        };
        ensure!(kept, "{change:?} deleted a timer before it wrote the rest");
    }
}

/// Distinct instants in the future, one minute apart.
///
/// # Errors
///
/// Returns an error when an instant is out of range.
pub(crate) fn instants() -> Result<[CompactDateTime; TIMES]> {
    let base = CompactDateTime::now()?.add_duration(CompactDuration::new(3600))?;
    let mut instants = [base; TIMES];
    for (index, instant) in instants.iter_mut().enumerate() {
        *instant = base.add_duration(CompactDuration::new(60 * index as u32))?;
    }
    Ok(instants)
}

/// Writes `call` at once.
async fn write<T: TriggerStore>(
    manager: &TimerManager<T>,
    key: &Key,
    instants: &[CompactDateTime; TIMES],
    call: Call,
) -> Result<()> {
    let instant = |index: u8| instants[usize::from(index)];
    let now = |index: u8| request(key, instant(index), Span::none(), &Context::new());
    match call {
        Call::Schedule(index) => manager.schedule(now(index)).await?,
        Call::Unschedule(index) => manager.unschedule(key, instant(index), APPLICATION).await?,
        Call::Clear => manager.unschedule_all(key, APPLICATION).await?,
        Call::Replace(index) => manager.clear_and_schedule(now(index)).await?,
    }
    Ok(())
}

/// Makes `call` at once through `context`.
///
/// # Errors
///
/// Returns an error when the call fails.
pub(crate) async fn issue<C: EventContext>(
    context: &C,
    instants: &[CompactDateTime; TIMES],
    call: Call,
) -> Result<()> {
    let instant = |index: u8| instants[usize::from(index)];
    let result = match call {
        Call::Schedule(index) => context.schedule(instant(index), APPLICATION).await,
        Call::Unschedule(index) => context.unschedule(instant(index), APPLICATION).await,
        Call::Clear => context.clear_scheduled(APPLICATION).await,
        Call::Replace(index) => {
            context
                .clear_and_schedule(instant(index), APPLICATION)
                .await
        }
    };
    result.map_err(|error| eyre!("{error}"))
}

/// Holds `call` in `change`. A schedule keeps the trace context `context`.
pub(crate) fn hold(
    change: &mut TimerChange,
    instants: &[CompactDateTime; TIMES],
    call: Call,
    context: &Context,
) {
    let time = |index: u8| instants[usize::from(index)];
    match call {
        Call::Schedule(index) => change.schedule(time(index), context.clone()),
        Call::Unschedule(index) => change.unschedule(time(index)),
        Call::Clear => change.clear(),
        Call::Replace(index) => change.clear_and_schedule(time(index), context.clone()),
    }
}

/// The sorted application timers of `key`.
async fn scheduled<T: TriggerStore>(
    manager: &TimerManager<T>,
    key: &Key,
) -> Result<Vec<CompactDateTime>> {
    let mut sorted = manager.scheduled_times(key, APPLICATION).await?;
    sorted.sort_unstable();
    Ok(sorted)
}

/// The held change of each attempt equals the calls written at once, on the
/// memory store.
#[test]
fn prop_held_timers_match_immediate_calls() {
    fn prop(attempts: Attempts) -> Result<()> {
        TEST_RUNTIME.block_on(async {
            let telemetry = Telemetry::new();
            let store = memory_store(test_segment("test-segment", 300_u32));
            let past = own_past_slabs(&store).await?;
            let (stream, manager, shutdown) =
                setup_timer_manager_with_store(store.clone(), ShutdownPhase::default(), &telemetry)
                    .await?;
            let (shutdown, events) = (shutdown.subscribe(), telemetry.subscribe());
            held_matches_immediate(&manager, &store, stream, past, shutdown, events, attempts).await
        })
    }
    QuickCheck::new().quickcheck(prop as fn(Attempts) -> Result<()>);
}
