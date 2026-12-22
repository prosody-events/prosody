//! A sequence of held application timer calls, as one net change.

use crate::Key;
use crate::consumer::event_context::EventContext;
use crate::otel::{context_with_parent, mark_failed};
use crate::timers::datetime::CompactDateTime;
use crate::timers::error::TimerManagerError;
use crate::timers::store::TriggerStore;
use crate::timers::{TimerManager, TimerRequest, TimerType};
use opentelemetry::Context;
use smallvec::SmallVec;
use std::borrow::Cow;
use std::fmt::Display;
use tracing::{Instrument, Span, info_span};

/// The timer type that a change holds.
const APPLICATION: TimerType = TimerType::Application;

/// The net change of a sequence of application timer calls. It keeps the
/// strongest clear of the calls and one entry for each distinct time. Each
/// schedule keeps the trace context of its call.
///
/// A flush of the change leaves the timers as the calls in order would. A
/// read through the change gives what `scheduled()` would give after the
/// calls. A flush gives the same timers over a store that a flush of the
/// first calls already changed.
///
/// One difference stays until a running delivery commits. After a
/// `clear_and_schedule`, a schedule and an unschedule of the firing time
/// leave that time's row in place when the calls run one by one. The change
/// writes no such row. The timers of both paths are equal again when the
/// delivery commits.
///
/// Only the leaf builds a change, as the handler calls its context. A key
/// with deferred timers also builds the change of its unschedules.
#[derive(Clone, Debug, Default)]
pub struct TimerChange(Change, pub(crate) Flush);

/// A commit applies a timer change immediately. The end of a call waits
/// for settlement before it makes a successor eligible.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) enum Flush {
    #[default]
    Commit,
    Final,
}

#[derive(Clone, Debug)]
enum Change {
    /// No clear.
    NoClear(Entries<Entry>),
    /// `clear_scheduled`, then these schedules. A firing timer keeps its row.
    ClearScheduled(Entries<Context>),
    /// `clear_and_schedule(time)`, then the other schedules. A firing timer
    /// loses its row. `unscheduled` marks a later unschedule of `time`. It is
    /// a flag, because `apply` writes the replace row before it deletes it.
    ClearAndSchedule {
        time: CompactDateTime,
        context: Context,
        unscheduled: bool,
        others: Entries<Context>,
    },
}

/// The last call at one time, without a clear after it.
#[derive(Clone, Debug)]
pub(crate) enum Entry {
    Schedule(Context),
    Unschedule,
}

/// Entries sorted by time, one for each time. Most attempts hold one timer.
type Entries<T> = SmallVec<[(CompactDateTime, T); 1]>;

impl Default for Change {
    fn default() -> Self {
        Self::NoClear(Entries::new())
    }
}

impl TimerChange {
    /// Adds a `schedule` at `time` with the call's trace context.
    pub(crate) fn schedule(&mut self, time: CompactDateTime, context: Context) {
        match &mut self.0 {
            Change::NoClear(entries) => set(entries, time, Entry::Schedule(context)),
            Change::ClearScheduled(entries) => set(entries, time, context),
            Change::ClearAndSchedule {
                time: replaced,
                context: current,
                unscheduled,
                ..
            } if *replaced == time => {
                *current = context;
                *unscheduled = false;
            }
            Change::ClearAndSchedule { others, .. } => set(others, time, context),
        }
    }

    /// Adds an `unschedule` at `time`.
    pub(crate) fn unschedule(&mut self, time: CompactDateTime) {
        match &mut self.0 {
            Change::NoClear(entries) => set(entries, time, Entry::Unschedule),
            Change::ClearAndSchedule {
                time: replaced,
                unscheduled,
                ..
            } if *replaced == time => *unscheduled = true,
            Change::ClearScheduled(others) | Change::ClearAndSchedule { others, .. } => {
                remove(others, time);
            }
        }
    }

    /// Adds a `clear_scheduled`. A clear after a `clear_and_schedule` keeps
    /// the stronger clear.
    pub(crate) fn clear(&mut self) {
        match &mut self.0 {
            Change::NoClear(_) | Change::ClearScheduled(_) => {
                self.0 = Change::ClearScheduled(Entries::new());
            }
            Change::ClearAndSchedule {
                unscheduled,
                others,
                ..
            } => {
                *unscheduled = true;
                others.clear();
            }
        }
    }

    /// Adds a `clear_and_schedule` at `time` with the call's trace context.
    pub(crate) fn clear_and_schedule(&mut self, time: CompactDateTime, context: Context) {
        self.0 = Change::ClearAndSchedule {
            time,
            context,
            unscheduled: false,
            others: Entries::new(),
        };
    }

    /// Adds the calls of `later` after the calls of this change. The result
    /// equals the change of both call sequences in order.
    pub(crate) fn merge(&mut self, later: &Self) {
        match &later.0 {
            Change::NoClear(entries) => {
                for (time, entry) in entries {
                    match entry {
                        Entry::Schedule(context) => self.schedule(*time, context.clone()),
                        Entry::Unschedule => self.unschedule(*time),
                    }
                }
            }
            Change::ClearScheduled(others) => {
                self.clear();
                for (time, context) in others {
                    self.schedule(*time, context.clone());
                }
            }
            Change::ClearAndSchedule {
                time,
                context,
                unscheduled,
                others,
            } => {
                self.clear_and_schedule(*time, context.clone());
                for (time, context) in others {
                    self.schedule(*time, context.clone());
                }
                if *unscheduled {
                    self.unschedule(*time);
                }
            }
        }
    }

    /// The calls at each time, or `None` when the change clears the timers.
    pub(crate) fn entries(&self) -> Option<&[(CompactDateTime, Entry)]> {
        match &self.0 {
            Change::NoClear(entries) => Some(entries),
            Change::ClearScheduled(_) | Change::ClearAndSchedule { .. } => None,
        }
    }

    /// A repeated request for the successor of a deferred timer keeps
    /// the trace of the first schedule.
    pub(crate) fn scheduled_context(&self, time: CompactDateTime) -> Option<&Context> {
        match &self.0 {
            Change::NoClear(entries) => {
                let Ok(index) = entries.binary_search_by_key(&time, |(at, _)| *at) else {
                    return None;
                };
                match &entries[index].1 {
                    Entry::Schedule(context) => Some(context),
                    Entry::Unschedule => None,
                }
            }
            Change::ClearAndSchedule {
                time: at,
                context,
                unscheduled,
                ..
            } if *at == time => (!*unscheduled).then_some(context),
            Change::ClearScheduled(others) | Change::ClearAndSchedule { others, .. } => {
                let Ok(index) = others.binary_search_by_key(&time, |(at, _)| *at) else {
                    return None;
                };
                Some(&others[index].1)
            }
        }
    }

    /// Split out a reload's own request. A clear cancels the successor
    /// unless a schedule survives at its time. The manager receives the rest.
    pub(crate) fn without(&self, time: CompactDateTime) -> (Option<Entry>, Cow<'_, Self>) {
        match &self.0 {
            Change::NoClear(entries) => {
                let Ok(index) = entries.binary_search_by_key(&time, |(at, _)| *at) else {
                    return (None, Cow::Borrowed(self));
                };
                let mut rest = entries.clone();
                let (_, request) = rest.remove(index);
                (
                    Some(request),
                    Cow::Owned(Self(Change::NoClear(rest), self.1)),
                )
            }
            Change::ClearAndSchedule {
                time: at,
                context,
                unscheduled,
                others,
            } if *at == time => {
                let request = if *unscheduled {
                    Entry::Unschedule
                } else {
                    Entry::Schedule(context.clone())
                };
                (
                    Some(request),
                    Cow::Owned(Self(Change::ClearScheduled(others.clone()), self.1)),
                )
            }
            Change::ClearScheduled(others) | Change::ClearAndSchedule { others, .. } => {
                let Ok(index) = others.binary_search_by_key(&time, |(at, _)| *at) else {
                    return (Some(Entry::Unschedule), Cow::Borrowed(self));
                };
                let mut rest = self.clone();
                rest.unschedule(time);
                (
                    Some(Entry::Schedule(others[index].1.clone())),
                    Cow::Owned(rest),
                )
            }
        }
    }

    /// Applies the change to `times`, a read of the scheduled times before
    /// the change.
    pub(crate) fn read(&self, times: &mut Vec<CompactDateTime>) {
        match &self.0 {
            Change::NoClear(entries) => {
                for (time, entry) in entries {
                    match entry {
                        Entry::Schedule(_) => times.push(*time),
                        Entry::Unschedule => times.retain(|listed| listed != time),
                    }
                }
            }
            Change::ClearScheduled(others) | Change::ClearAndSchedule { others, .. } => {
                times.clear();
                times.extend(others.iter().map(|(time, _)| *time));
            }
        }
        if let Change::ClearAndSchedule {
            time,
            unscheduled: false,
            ..
        } = &self.0
        {
            times.push(*time);
        }
        times.sort_unstable();
        times.dedup();
    }
}

/// Applies `change` to the timers of `key`. It writes new rows before it
/// deletes old ones. The one exception is a change whose only deleting call
/// is `clear_and_schedule`. That call writes its own timer first, and the
/// other schedules follow it.
///
/// # Errors
///
/// Returns the first failure of a timer operation. A second call applies the
/// rest.
pub(crate) async fn apply<T: TriggerStore>(
    timers: &TimerManager<T>,
    key: &Key,
    change: &TimerChange,
) -> Result<(), TimerManagerError<T::Error>> {
    match &change.0 {
        Change::NoClear(entries) => {
            for (time, entry) in entries {
                if let Entry::Schedule(context) = entry {
                    schedule(timers, key, *time, context).await?;
                }
            }
            for (time, entry) in entries {
                if let Entry::Unschedule = entry {
                    timers.unschedule(key, *time, APPLICATION).await?;
                }
            }
        }
        Change::ClearScheduled(entries) => {
            for (time, context) in entries {
                schedule(timers, key, *time, context).await?;
            }
            let kept = entries.iter().map(|(time, _)| *time).collect();
            timers.unschedule_except(key, APPLICATION, kept).await?;
        }
        Change::ClearAndSchedule {
            time,
            context,
            unscheduled,
            others,
        } => {
            let span = info_span!(
                "clear_and_schedule",
                key = %key,
                timer.fire_time = %time.to_rfc3339(),
                timer.type = ?APPLICATION,
            );
            let request = request(key, *time, span.clone(), context);
            traced(&span, timers.clear_and_schedule(request)).await?;
            for (time, context) in others {
                schedule(timers, key, *time, context).await?;
            }
            if *unscheduled {
                timers.unschedule(key, *time, APPLICATION).await?;
            }
        }
    }
    Ok(())
}

/// Applies `change` through the timer calls of `context`, one by one. A
/// context call cannot clear all timers except a set, so the clear step runs
/// first. The calls start their spans in the current span, so each timer
/// keeps the trace of its event, but not of its call.
///
/// # Errors
///
/// Returns the first failure of a timer call. A second call applies the rest.
pub(crate) async fn apply_by_calls<C: EventContext>(
    context: &C,
    change: &TimerChange,
) -> Result<(), C::Error> {
    match &change.0 {
        Change::NoClear(entries) => {
            for (time, entry) in entries {
                if let Entry::Schedule(_) = entry {
                    context.schedule(*time, APPLICATION).await?;
                }
            }
            for (time, entry) in entries {
                if let Entry::Unschedule = entry {
                    context.unschedule(*time, APPLICATION).await?;
                }
            }
        }
        Change::ClearScheduled(entries) => {
            context.clear_scheduled(APPLICATION).await?;
            for (time, _) in entries {
                context.schedule(*time, APPLICATION).await?;
            }
        }
        Change::ClearAndSchedule {
            time,
            unscheduled,
            others,
            ..
        } => {
            context.clear_and_schedule(*time, APPLICATION).await?;
            for (time, _) in others {
                context.schedule(*time, APPLICATION).await?;
            }
            if *unscheduled {
                context.unschedule(*time, APPLICATION).await?;
            }
        }
    }
    Ok(())
}

/// Schedules one held timer in a span like the span of a `schedule` call.
async fn schedule<T: TriggerStore>(
    timers: &TimerManager<T>,
    key: &Key,
    time: CompactDateTime,
    context: &Context,
) -> Result<(), TimerManagerError<T::Error>> {
    let span = info_span!(
        "schedule",
        key = %key,
        timer.fire_time = %time.to_rfc3339(),
        timer.type = ?APPLICATION,
    );
    let request = request(key, time, span.clone(), context);
    traced(&span, timers.schedule(request)).await
}

/// The request of a held timer. Its span is a child of the call's trace
/// context, so the trigger keeps the trace of the call.
fn request(key: &Key, time: CompactDateTime, span: Span, context: &Context) -> TimerRequest {
    context_with_parent(&span, context.clone());
    TimerRequest::new(key.clone(), time, APPLICATION, span)
}

/// Runs `write` in `span`, and marks the span failed on an error.
async fn traced<F, E>(span: &Span, write: F) -> Result<(), E>
where
    F: Future<Output = Result<(), E>>,
    E: Display,
{
    write
        .instrument(span.clone())
        .await
        .inspect_err(|error| mark_failed(span, error))
}

/// Sets the entry at `time`.
fn set<T>(entries: &mut Entries<T>, time: CompactDateTime, value: T) {
    match entries.binary_search_by_key(&time, |(time, _)| *time) {
        Ok(index) => entries[index].1 = value,
        Err(index) => entries.insert(index, (time, value)),
    }
}

/// Removes the entry at `time`.
fn remove<T>(entries: &mut Entries<T>, time: CompactDateTime) {
    if let Ok(index) = entries.binary_search_by_key(&time, |(time, _)| *time) {
        entries.remove(index);
    }
}

#[cfg(test)]
pub(crate) mod tests;
