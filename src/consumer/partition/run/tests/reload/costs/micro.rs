//! Two isolated loops of the reload run path, each against the alternative
//! that a review proposed.
//!
//! The removal of a completed prefix from the memory defer queue keeps the
//! entries after the bound, with `retain` over the whole queue or by removal
//! of the minimum up to the bound. The dedup fold decides whether a call
//! reads the store, with a search of the known ids or with the length of
//! the known prefix. Each loop keeps the check for a repeated id.

use std::collections::BTreeSet;
use std::hint::black_box;
use std::io::{Write, stdout};
use std::time::{Duration, Instant};

use color_eyre::eyre::{Result, ensure};
use uuid::Uuid;

use super::{TRIALS, median};
use crate::Offset;

/// The entries of the queue.
const ENTRIES: i64 = 32_768;

/// The distance between two neighbor offsets of the queue.
const GAP: i64 = 13;

/// The entries that each removal completes.
const PREFIX: i64 = 32;

/// The queues that one trial of a single removal uses.
const QUEUES: usize = 32;

/// The ids of one run.
const IDS: usize = 32;

/// The runs that one trial of the fold processes.
const RUNS: u32 = 100_000;

/// A removal of the entries through a bound.
type Remove = fn(&mut BTreeSet<Offset>, Offset);

/// Removes the entries through `through` with `retain`.
fn retain(queue: &mut BTreeSet<Offset>, through: Offset) {
    queue.retain(|&offset| offset > through);
}

/// Removes the minimum while it is at most `through`.
fn minimum(queue: &mut BTreeSet<Offset>, through: Offset) {
    while queue.first().is_some_and(|&first| first <= through) {
        queue.pop_first();
    }
}

/// The full queue, with a gap between neighbor offsets.
fn queue() -> BTreeSet<Offset> {
    (0..ENTRIES).map(|index| index * GAP).collect()
}

/// The bounds of a drain, one per completed prefix.
fn drain() -> Vec<Offset> {
    (1..=ENTRIES / PREFIX)
        .map(|prefix| (prefix * PREFIX - 1) * GAP)
        .collect()
}

/// The time of `remove` for each bound of `bounds`, in order, on each of
/// `queues`.
fn time(remove: Remove, mut queues: Vec<BTreeSet<Offset>>, bounds: &[Offset]) -> Duration {
    let start = Instant::now();
    for queue in &mut queues {
        for &bound in bounds {
            remove(black_box(queue), black_box(bound));
        }
    }
    let elapsed = start.elapsed();
    drop(black_box(queues));
    elapsed
}

/// The median time of each removal over `bounds`, on `copies` copies of the
/// full queue for each trial. Construction and copies are outside the timer.
fn compare(bounds: &[Offset], copies: usize) -> (Duration, Duration) {
    let full = queue();
    let mut times = [Vec::new(), Vec::new()];
    for _ in 0..TRIALS {
        for (slot, remove) in [retain as Remove, minimum].into_iter().enumerate() {
            let queues = vec![full.clone(); copies];
            times[slot].push(time(remove, queues, bounds));
        }
    }
    let [retained, removed] = times.map(median);
    let copies = u32::try_from(copies).unwrap_or(u32::MAX);
    (retained / copies, removed / copies)
}

/// Whether call `index` reads the store: its id is not one of `known`.
fn searched(ids: &[Uuid], known: &[Uuid]) -> usize {
    let mut work = 0;
    for (index, id) in ids.iter().enumerate().skip(1) {
        let read = known.iter().all(|known| known != id);
        let repeated = ids[..index].contains(id);
        work += usize::from(read) + usize::from(repeated);
    }
    work
}

/// Whether call `index` reads the store: it is after the `known` prefix.
fn prefixed(ids: &[Uuid], known: usize) -> usize {
    let mut work = 0;
    for (index, id) in ids.iter().enumerate().skip(1) {
        let read = index > known;
        let repeated = ids[..index].contains(id);
        work += usize::from(read) + usize::from(repeated);
    }
    work
}

/// Both removals leave the same queue after each bound, through gaps,
/// equality, repeats, the maximum offset, and an empty suffix. Then the
/// test prints the median time of each.
#[test]
#[ignore = "prints measurements; run it in an optimized build"]
fn prefix_removal() -> Result<()> {
    let drain = drain();
    let last = (ENTRIES - 1) * GAP;
    let edges = [
        -1,
        0,
        5,
        5,
        31 * GAP,
        31 * GAP + 7,
        last - 1,
        last,
        last,
        Offset::MAX,
    ];
    for bounds in [&drain[..], &edges] {
        let (mut retained, mut removed) = (queue(), queue());
        for &bound in bounds {
            retain(&mut retained, bound);
            minimum(&mut removed, bound);
            ensure!(retained == removed, "the queues differ after {bound}");
        }
        ensure!(
            retained.is_empty(),
            "the bounds left {} entries",
            retained.len()
        );
    }

    writeln!(
        stdout(),
        "removal of a completed prefix; median of {TRIALS} alternating trials"
    )?;
    let cases: [(&str, &[Offset], usize); 4] = [
        ("drain, 1024 removals", &drain, 1),
        ("one prefix of 32", &drain[..1], QUEUES),
        ("one prefix, then repeat", &[drain[0], drain[0]], QUEUES),
        ("whole queue at maximum", &[Offset::MAX], QUEUES),
    ];
    for (name, bounds, copies) in cases {
        let (retained, removed) = compare(bounds, copies);
        writeln!(
            stdout(),
            "{name:<26} retain {retained:>10.2?}  minimum {removed:>10.2?}"
        )?;
    }
    Ok(())
}

/// Both decisions read the same calls for distinct ids, with full, partial,
/// and no knowledge. Then the test prints the median time of a run of each.
#[test]
#[ignore = "prints measurements; run it in an optimized build"]
fn known_id_decision() -> Result<()> {
    let ids: Vec<Uuid> = (0..IDS).map(|_| Uuid::new_v4()).collect();
    writeln!(
        stdout(),
        "dedup decision for a run of {IDS} ids; median of {TRIALS} alternating trials"
    )?;
    for (name, known) in [("live", IDS - 1), ("partial", IDS / 2), ("reload", 0)] {
        let list = &ids[1..=known];
        ensure!(
            searched(&ids, list) == prefixed(&ids, known),
            "the decisions differ with {known} known ids"
        );
        let mut times = [Vec::new(), Vec::new()];
        for _ in 0..TRIALS {
            let start = Instant::now();
            for _ in 0..RUNS {
                black_box(searched(black_box(&ids), black_box(list)));
            }
            times[0].push(start.elapsed() / RUNS);
            let start = Instant::now();
            for _ in 0..RUNS {
                black_box(prefixed(black_box(&ids), black_box(known)));
            }
            times[1].push(start.elapsed() / RUNS);
        }
        let [search, prefix] = times.map(median);
        writeln!(
            stdout(),
            "{name:<8} search {search:>8.2?}  prefix {prefix:>8.2?}"
        )?;
    }
    Ok(())
}
