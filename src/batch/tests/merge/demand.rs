//! Tests of the group rule for each demand. The leaf handler gets the demand
//! of each attempt, and a retry or a reload joins a group by the same rule as
//! a first attempt.

use super::erased::Erased;
use super::script::{Attempt, Case, Key, Kind, Route};
use super::subject::{Subject, Typed};
use super::{GROUP_CAPACITY, MAX_WAIT, run_case};
use crate::batch::tests::probe::{Call, Log, PLAIN, Script, Step};
use crate::batch::tests::{on_paused, paused, verdict};
use crate::state::session::StageStatus;
use color_eyre::eyre::{Result, ensure};
use quickcheck::{QuickCheck, TestResult};
use std::num::NonZeroUsize;
use std::time::Duration;
use tokio::time::Instant;

/// What a case did. The objects have no numbers, and the calls of one
/// instant have no order, so only a change of behavior changes a trace.
#[derive(Debug, Eq, PartialEq)]
struct Trace {
    /// The outcome and the time of each attempt.
    attempts: Vec<(Option<bool>, Duration)>,
    /// Each call on an object, in sorted order.
    calls: Vec<Logged>,
}

/// One call on an object, without the number of the object.
#[derive(Debug, Eq, Ord, PartialEq, PartialOrd)]
struct Logged {
    def: usize,
    call: Call,
    ok: Option<bool>,
    /// The records of the object, in sorted order.
    records: Vec<usize>,
    members: usize,
    /// The time from the start of the case.
    at: Duration,
}

/// Demand never changes a group. The property runs a case twice on a paused
/// clock, and the second run changes the route of every attempt. Both runs
/// give the same group members, flushed work, outcomes, and times.
#[test]
fn prop_demand_never_changes_a_group() {
    QuickCheck::new().quickcheck((|case| same_trace::<Typed>(&case)) as fn(Case) -> TestResult);
}

/// [`prop_demand_never_changes_a_group`] through the batch of a language
/// client.
#[test]
fn prop_erased_demand_never_changes_a_group() {
    QuickCheck::new().quickcheck((|case| same_trace::<Erased>(&case)) as fn(Case) -> TestResult);
}

/// Two keys share one group flush of each definition, whatever their demand.
/// The test runs two live keys, a live key and a deferred key, and two
/// deferred keys. The first key has a message, an excise, or a timer. The
/// second key runs two messages, as a reload of a deferred key does. Each
/// member merges into the group, and no member flushes alone.
#[test]
fn live_and_deferred_keys_share_a_group() -> Result<()> {
    let routes = [
        (Route::Normal, Route::Normal),
        (Route::Normal, Route::Failure),
        (Route::Failure, Route::Failure),
    ];
    for (first, second) in routes {
        for kind in [Kind::Message, Kind::Excise, Kind::Timer] {
            let case = Case {
                defs: [PLAIN; 2],
                max_waits: [MAX_WAIT; 2],
                capacity: GROUP_CAPACITY,
                keys: vec![key(0, first, kind, 1), key(1, second, Kind::Message, 2)],
                close: None,
                revoke: None,
                joins: true,
            };
            for result in [
                paused(one_group::<Typed>(case.clone())),
                paused(one_group::<Erased>(case.clone())),
            ] {
                ensure!(!result.is_failure(), "{case:?}: {result:?}");
            }
        }
    }
    Ok(())
}

/// A drop of an attempt at the instant that its work ends gives one trace.
/// The attempt polls first, so it holds its record before it drops. This is
/// a shrunk failure of [`prop_demand_never_changes_a_group`]: its two runs
/// once broke this tie in different orders.
#[test]
fn a_drop_at_the_end_of_the_work_gives_one_trace() -> Result<()> {
    let script = |pre_flushes, size, messages, fails, late| Script {
        pre_flushes,
        max_size: NonZeroUsize::new(size),
        max_messages: NonZeroUsize::new(messages),
        fails,
        late,
    };
    let mut attempt = key(1, Route::Normal, Kind::Excise, 1);
    attempt.attempts[0] = Attempt {
        uses: [true, false],
        poison: [false, true],
        work: Duration::from_millis(50),
        stage: Duration::from_millis(100),
        status: StageStatus::Rejected,
        drop: Some(Duration::from_millis(50)),
        ..attempt.attempts[0]
    };
    let case = Case {
        defs: [
            script(false, 3, 0, Some(Step::PreFlush), true),
            script(true, 4, 1, None, false),
        ],
        max_waits: [Duration::from_millis(50), Duration::from_millis(250)],
        capacity: 2,
        keys: vec![attempt],
        close: None,
        revoke: None,
        joins: false,
    };
    // The order of an unbiased tie changes with each runtime.
    for run in 0_u8..16 {
        let trace = on_paused(trace::<Typed>(&case))?;
        let held = (trace.calls.iter()).any(|logged| logged.def == 0 && logged.call == Call::Made);
        ensure!(held, "run {run} dropped before its work held: {trace:#?}");
    }
    Ok(())
}

/// Checks [`prop_demand_never_changes_a_group`] for one case. Each trace runs
/// on its own runtime, so both start from the same clock. A case with fewer
/// than two member places runs no attempt, so the property discards it.
fn same_trace<S: Subject>(case: &Case) -> TestResult {
    if case.capacity < 2 {
        return TestResult::discard();
    }
    let first = on_paused(trace::<S>(case));
    verdict(first.and_then(|first| {
        let second = on_paused(trace::<S>(&case.flipped()))?;
        ensure!(
            first == second,
            "the demand changed the case:\n{first:#?}\n{second:#?}"
        );
        Ok(())
    }))
}

/// Runs `case`, checks every oracle of the merger property, and returns its
/// trace.
async fn trace<S: Subject>(case: &Case) -> Result<Trace> {
    let (log, start) = (Log::default(), Instant::now());
    let ended = run_case::<S>(case, &log).await?;
    let attempts = ended.iter().map(|end| (end.ok, end.took)).collect();
    let mut calls: Vec<_> = (log.entries().into_iter())
        .map(|mut entry| {
            entry.records.sort_unstable();
            Logged {
                def: entry.def,
                call: entry.call,
                ok: entry.ok,
                records: entry.records,
                members: entry.members.len(),
                at: entry.at.duration_since(start),
            }
        })
        .collect();
    calls.sort();
    Ok(Trace { attempts, calls })
}

/// Runs the two keys of `case`, and checks that each definition flushed
/// once, as a group of both attempts that merged both members.
async fn one_group<S: Subject>(case: Case) -> Result<()> {
    let log = Log::default();
    run_case::<S>(&case, &log).await?;
    let entries = log.entries();
    for def in 0..2 {
        let flushes: Vec<_> = (entries.iter())
            .filter(|entry| entry.def == def && entry.ok_flush())
            .collect();
        let merged = (entries.iter())
            .filter(|entry| entry.def == def && entry.call == Call::Merged)
            .count();
        let shared = flushes.first().filter(|_| flushes.len() == 1);
        ensure!(
            shared.is_some_and(|flush| flush.members.len() == 2 && flush.records.len() == 3),
            "definition {def} flushed {flushes:?}"
        );
        ensure!(merged == 2, "definition {def} merged {merged} members");
    }
    Ok(())
}

/// A key on partition `partition` with one clean attempt of `calls` calls.
fn key(partition: usize, route: Route, kind: Kind, calls: usize) -> Key {
    Key {
        partition,
        attempts: vec![Attempt {
            uses: [true; 2],
            poison: [false; 2],
            fails: false,
            calls,
            work: Duration::ZERO,
            stage: Duration::ZERO,
            status: StageStatus::Ready,
            route,
            kind,
            drop: None,
        }],
    }
}
