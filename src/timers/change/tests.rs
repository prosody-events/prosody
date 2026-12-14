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
//! `clear_and_schedule` deletes in its own write, so it is the one exception.
//!
//! In some cases, a delivery of each key runs through all attempts. Then the
//! first key keeps the row of the delivery until a `clear_and_schedule` at
//! another time deletes it, and only a schedule writes it again. The held
//! keys must store no row that the first key does not store. The first key
//! can store one more row, at the firing time. After the deliveries commit,
//! the three keys must store equal rows.

use super::{APPLICATION, Change, Entry, TimerChange, apply, apply_by_calls, request};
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
use crate::timers::store::TriggerStore;
use crate::timers::store::memory::memory_store;
use crate::timers::test_support::{own_past_slabs, setup_timer_manager_with_store, test_segment};
use crate::timers::{FiringTimer, PendingTimer, TimerManager};
use color_eyre::eyre::{OptionExt, Result, bail, ensure, eyre};
use futures::{Stream, StreamExt, TryStreamExt, pin_mut};
use opentelemetry::Context;
use quickcheck::{Arbitrary, Gen, QuickCheck};
use serde_json::Value;
use std::time::Duration;
use tokio::sync::broadcast::Receiver;
use tokio::sync::broadcast::error::TryRecvError;
use tokio::sync::watch;
use tokio::time::timeout;
use tracing::Span;
use uuid::Uuid;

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
/// is past, and its delivery runs on each key through all attempts.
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
        Self {
            firing: bool::arbitrary(g),
            calls: (0..attempts)
                .map(|_| {
                    let calls = usize::arbitrary(g) % 7;
                    (0..calls).map(|_| Call::arbitrary(g)).collect()
                })
                .collect(),
        }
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

    // Whether the first key stores the row of the running delivery.
    let mut firing_row = firing.is_some();
    for calls in attempts.calls {
        let mut change = TimerChange::default();
        for call in calls {
            write(manager, &immediate, &instants, call).await?;
            firing_row = match call {
                Call::Schedule(0) | Call::Replace(0) => firing.is_some(),
                Call::Replace(_) => false,
                Call::Schedule(_) | Call::Unschedule(_) | Call::Clear => firing_row,
            };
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
        let rows = stored(store, &immediate).await?;
        ensure!(
            firing.is_none_or(|time| rows.contains(&time) == firing_row),
            "{immediate} stores {rows:?}, but the firing row is stored: {firing_row}"
        );
        for key in [&held, &replayed] {
            let theirs = stored(store, key).await?;
            ensure!(
                theirs.iter().all(|time| rows.contains(time))
                    && rows
                        .iter()
                        .all(|time| theirs.contains(time) || Some(*time) == firing),
                "{key} stores {theirs:?} after {change:?}, and {immediate} stores {rows:?}"
            );
        }
    }

    for delivery in deliveries {
        delivery.commit().await;
    }
    let rows = stored(store, &immediate).await?;
    for key in [&held, &replayed] {
        let theirs = stored(store, key).await?;
        ensure!(
            theirs == rows,
            "after the commits, {key} stores {theirs:?}, and {immediate} stores {rows:?}"
        );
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
/// `clear_and_schedule` deletes the old timers in one write. After it, only
/// the timers in both `before` and `after` must stay, except its other
/// schedules. The check skips the `firing` time, because its row stays
/// while its delivery runs, and a schedule of it causes no event.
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

/// The sorted application timer rows of `key` in `store`.
async fn stored<T: TriggerStore>(store: &T, key: &Key) -> Result<Vec<CompactDateTime>> {
    let mut sorted: Vec<_> = store.get_key_times(APPLICATION, key).try_collect().await?;
    sorted.sort_unstable();
    Ok(sorted)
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

/// The position of a call in its sequence, as a value of its trace context.
#[derive(Clone, Copy, Debug, PartialEq)]
struct Tag(usize);

/// A scheduled time and the [`Tag`] of its trace context.
type Tagged = (CompactDateTime, Option<Tag>);

/// The times, flags, and trace tags of a change. A `NoClear` entry has a tag
/// only for a schedule. A replace has a tag only when no later call
/// unscheduled its time.
#[derive(Debug, PartialEq)]
enum Shape {
    NoClear(Vec<(CompactDateTime, bool, Option<Tag>)>),
    ClearScheduled(Vec<Tagged>),
    ClearAndSchedule(Tagged, bool, Vec<Tagged>),
}

/// The shape of `change`.
fn shape(change: &TimerChange) -> Shape {
    let tag = |context: &Context| context.get::<Tag>().copied();
    let tagged = |others: &[(CompactDateTime, Context)]| {
        (others.iter())
            .map(|(at, context)| (*at, tag(context)))
            .collect()
    };
    match &change.0 {
        Change::NoClear(entries) => Shape::NoClear(
            (entries.iter())
                .map(|(at, entry)| match entry {
                    Entry::Schedule(context) => (*at, true, tag(context)),
                    Entry::Unschedule => (*at, false, None),
                })
                .collect(),
        ),
        Change::ClearScheduled(others) => Shape::ClearScheduled(tagged(others)),
        Change::ClearAndSchedule {
            time,
            context,
            unscheduled,
            others,
        } => {
            // The apply deletes the row of an unscheduled replace, so its
            // context does not count. A clear forgets the schedules before
            // it, so a merge keeps the context of the replace call there.
            let context = (!*unscheduled).then(|| tag(context)).flatten();
            Shape::ClearAndSchedule((*time, context), *unscheduled, tagged(others))
        }
    }
}

/// The merge of the changes of two call sequences equals the change of both
/// sequences in order. Each schedule keeps the trace context of its own
/// call. A merged change then reads and applies as those calls.
#[test]
fn prop_merge_equals_the_calls_in_order() {
    QuickCheck::new().quickcheck(merge_equals_the_calls as fn(Vec<Call>, Vec<Call>) -> Result<()>);
}

/// A later change schedules the time of a replace, and then clears. Its
/// change forgets the schedule, so the merge keeps the context of the
/// replace. The apply deletes that row.
#[test]
fn a_cleared_replace_merges_as_the_calls_in_order() -> Result<()> {
    merge_equals_the_calls(vec![Call::Replace(1)], vec![Call::Schedule(1), Call::Clear])
}

/// Checks that the merge of the changes of `first` and `second` has the
/// [`Shape`] of the change of both in order.
fn merge_equals_the_calls(first: Vec<Call>, second: Vec<Call>) -> Result<()> {
    let instants = instants()?;
    let held = |calls: &[(usize, Call)]| {
        let mut change = TimerChange::default();
        for &(at, call) in calls {
            hold(
                &mut change,
                &instants,
                call,
                &Context::new().with_value(Tag(at)),
            );
        }
        change
    };
    let split = first.len();
    let calls: Vec<_> = first.into_iter().chain(second).enumerate().collect();
    let (before, after) = calls.split_at(split);
    let mut merged = held(before);
    merged.merge(&held(after));
    let whole = held(&calls);
    ensure!(
        shape(&merged) == shape(&whole),
        "the merge gave {merged:?}, not {whole:?}"
    );
    Ok(())
}
