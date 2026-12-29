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
/// only for a schedule.
#[derive(Debug, PartialEq)]
enum Shape {
    NoClear(Vec<(CompactDateTime, bool, Option<Tag>)>),
    ClearScheduled(Vec<Tagged>),
    ClearAndSchedule(Tagged, Vec<Tagged>),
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
            others,
        } => Shape::ClearAndSchedule((*time, tag(context)), tagged(others)),
    }
}

/// The merge of the changes of two call sequences equals the change of both
/// sequences in order. Each schedule keeps the trace context of its own
/// call. A merged change then reads and applies as those calls.
#[test]
fn prop_merge_equals_the_calls_in_order() {
    QuickCheck::new().quickcheck(merge_equals_the_calls as fn(Vec<Call>, Vec<Call>) -> Result<()>);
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
