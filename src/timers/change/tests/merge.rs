//! The merge of two held timer changes against the calls in order.

use super::{Call, hold, instants};
use crate::timers::change::{Change, Entry, TimerChange};
use crate::timers::datetime::CompactDateTime;
use color_eyre::eyre::{Result, ensure};
use opentelemetry::Context;
use quickcheck::QuickCheck;
use std::collections::BTreeMap;

/// The position of a call in its sequence, as a value of its trace context.
#[derive(Clone, Copy, Debug, PartialEq)]
struct Tag(usize);

/// What a change does: whether it clears, and the call at each time. A schedule
/// has the [`Tag`] of its trace context, and an unschedule has none. A replace
/// does the same as a clear and a schedule, at a lower cost.
#[derive(Debug, PartialEq)]
struct Meaning {
    clears: bool,
    calls: BTreeMap<CompactDateTime, Option<Tag>>,
}

/// The meaning of `change`.
fn meaning(change: &TimerChange) -> Meaning {
    let tag = |context: &Context| context.get::<Tag>().copied();
    let mut calls = BTreeMap::new();
    match &change.0 {
        Change::NoClear(entries) => calls.extend(entries.iter().map(|(at, entry)| match entry {
            Entry::Schedule(context) => (*at, tag(context)),
            Entry::Unschedule => (*at, None),
        })),
        Change::ClearScheduled(others) | Change::ClearAndSchedule { others, .. } => {
            calls.extend(others.iter().map(|(at, context)| (*at, tag(context))));
        }
    }
    if let Change::ClearAndSchedule { time, context, .. } = &change.0 {
        calls.insert(*time, tag(context));
    }
    Meaning {
        clears: !matches!(change.0, Change::NoClear(_)),
        calls,
    }
}

/// The merge of the changes of two call sequences does the same as the change
/// of both sequences in order. Each schedule keeps the trace context of its own
/// call. A merge also keeps the cheap replace when the calls in order do.
#[test]
fn prop_merge_equals_the_calls_in_order() {
    QuickCheck::new().quickcheck(merge_equals_the_calls as fn(Vec<Call>, Vec<Call>) -> Result<()>);
}

/// Checks that the merge of the changes of `first` and `second` has the
/// [`Meaning`] of the change of both in order.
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
        meaning(&merged) == meaning(&whole),
        "the merge gave {merged:?}, not {whole:?}"
    );
    let replaces = |change: &TimerChange| matches!(change.0, Change::ClearAndSchedule { .. });
    ensure!(
        replaces(&merged) || !replaces(&whole),
        "the merge {merged:?} lost the replace of {whole:?}"
    );
    Ok(())
}
