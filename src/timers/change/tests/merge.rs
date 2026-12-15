//! The merge of two held timer changes against the calls in order.

use super::{Call, hold, instants};
use crate::timers::change::{Change, Entry, TimerChange};
use crate::timers::datetime::CompactDateTime;
use color_eyre::eyre::{Result, ensure};
use opentelemetry::Context;
use quickcheck::QuickCheck;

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
