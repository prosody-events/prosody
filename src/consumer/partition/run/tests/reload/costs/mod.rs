//! The cost of each completed entry of a deferred queue, with single reloads
//! and with reload runs, on memory stores.
//!
//! Each case seeds the same queue of one key and fires its retry timer until
//! the queue drains. It counts the handler calls, the fires, the store reads
//! and writes, and the loads. The tests are ignored, because they print
//! measurements and check no rule. Run them in an optimized build:
//!
//! ```text
//! cargo test --release --lib reload::costs -- --ignored --nocapture --test-threads 1
//! ```
//!
//! `PROSODY_COSTS_WORST` adds one run limit to the worst case, such as 512.

use std::env;
use std::io::{Write, stdout};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use color_eyre::eyre::{Result, ensure};
use serde_json::json;
use tracing::Span;
use uuid::Uuid;

use super::owner::reload;
use super::serve::serve;
use super::store::{Crashing, CrashingDedup, Gate, Point};
use super::{Crash, KEY};
use crate::batch::tests::probe::PLAIN;
use crate::consumer::middleware::deduplication::MemoryDeduplicationStore;
use crate::consumer::middleware::defer::message::store::MessageDeferStore;
use crate::consumer::middleware::defer::message::store::memory::MemoryMessageDeferStore;
use crate::consumer::middleware::tests::test_support::paused;
use crate::consumer::partition::ShutdownPhase;
use crate::consumer::partition::dispatch::Services;
use crate::consumer::partition::run::tests::{IDENTITY, Leaf, Script, Step, registry};
use crate::state::manager::test_manager;
use crate::state::memory::{MemoryCellStore, MemoryCells};
use crate::telemetry::Telemetry;
use crate::timers::datetime::CompactDateTime;
use crate::timers::store::memory::memory_store;
use crate::timers::test_support::{own_past_slabs, setup_timer_manager_with_store, test_segment};
use crate::timers::{TimerType, Trigger};
use crate::{Key, Offset, Topic};
use loader::Counting;

mod loader;
mod micro;

/// The run limit of the default settings: half of `max_uncommitted`.
const DEFAULT_RUN: usize = 32;

/// The trials of each timed case. The report takes their median.
const TRIALS: usize = 7;

/// The loader permits of a case without a permit limit.
const MANY: usize = 1000;

/// One case: the steps of the queue, the run limit, the loader permits, and
/// whether each call holds its message in a batch object.
#[derive(Clone, Copy)]
struct Case<'a> {
    name: &'a str,
    steps: &'a [Step],
    limit: usize,
    permits: usize,
    batch: bool,
}

/// What one case cost until its queue drained.
#[derive(Debug, Default)]
struct Costs {
    fires: usize,
    calls: usize,
    /// Reads of the queue head.
    heads: usize,
    /// Reads of the offsets after a head.
    slices: usize,
    /// Offsets that the slice reads returned.
    rows: usize,
    /// Dedup reads.
    exists: usize,
    /// Dedup records.
    records: usize,
    /// Removals of a completed prefix.
    removes: usize,
    /// Loads that waited for a permit.
    waits: usize,
    /// Loads that took a permit only when one was free.
    tries: usize,
    /// Tries that failed.
    refused: usize,
    /// Tries that loaded a record that no call took.
    wasted: usize,
    /// The most permits that records held at once.
    peak: usize,
}

impl Case<'_> {
    /// Drains the queue of the case, and returns what it cost.
    async fn drive(self) -> Result<Costs> {
        let key = Key::from(KEY);
        let (topic, partition) = (Topic::from(IDENTITY.topic), IDENTITY.partition);
        let loader = Counting::new(self.permits);
        let queue = MemoryMessageDeferStore::new();
        for index in 0..self.steps.len() {
            let offset = Offset::try_from(index)?;
            let message = json!({});
            loader
                .inner
                .store_message(topic, partition, offset, key.clone(), message);
            if index == 0 {
                queue.defer_first_message(&key, offset).await?;
            } else {
                queue.defer_additional_message(&key, offset).await?;
            }
        }

        let timers = memory_store(test_segment("costs", 300_u32));
        own_past_slabs(&timers).await?;
        let telemetry = Telemetry::new();
        let (stream, timers, shutdown) =
            setup_timer_manager_with_store(timers, ShutdownPhase::Running, &telemetry).await?;
        let script = Script {
            batch: self.batch.then_some(PLAIN),
            ..Script::one_key(self.steps, 1)
        };
        let leaf = Leaf::new(Arc::new(script), None);
        let gate = Gate::new(Crash::Never);
        let dedup = CrashingDedup {
            inner: MemoryDeduplicationStore::new(),
            gate: gate.clone(),
        };
        let crashing = Crashing {
            inner: queue.clone(),
            gate: gate.clone(),
        };
        let handler = reload(
            leaf.clone(),
            dedup.clone(),
            crashing,
            loader.clone(),
            &telemetry,
        )?;
        let state = MemoryCellStore::new(MemoryCells::new());
        let segment = Uuid::new_v4();
        let manager = test_manager(state, dedup, registry()?, segment, (), loader.clone());
        let now = CompactDateTime::now()?;
        let fire = Trigger::new(
            key.clone(),
            now,
            TimerType::DeferredMessage,
            Span::current(),
        );
        timers.schedule_trigger(fire).await?;

        let shutdown_rx = shutdown.subscribe();
        let services = Services {
            shutdown_rx: &shutdown_rx,
            timer_manager: &timers,
            state_manager: &manager,
        };
        let bound = 4 * self.steps.len() + 8;
        let served = serve(
            stream,
            &handler,
            services,
            &timers,
            (bound, self.limit),
            None,
        );
        let fires = Box::pin(served).await?;
        shutdown.send_replace(ShutdownPhase::Cancelling);

        let left = queue.get_next_deferred_message(&key).await?;
        ensure!(left.is_none(), "the queue kept {left:?}");
        let back = loader.inner.available_permits();
        ensure!(back == self.permits, "only {back} loader permits are back");

        let calls = leaf.calls.load(Ordering::SeqCst);
        let counts = &loader.counts;
        let waits = counts.waits.load(Ordering::SeqCst);
        let tries = counts.tries.load(Ordering::SeqCst);
        let refused = counts.refused.load(Ordering::SeqCst);
        // Each waited load gives one call, so the other calls took a tried
        // record.
        let wasted = (tries - refused).saturating_sub(calls.saturating_sub(waits));
        Ok(Costs {
            fires,
            calls,
            heads: gate.passed(Point::Read),
            slices: gate.passed(Point::Slice),
            rows: gate.rows(),
            exists: gate.exists(),
            records: gate.passed(Point::Record),
            removes: gate.passed(Point::Remove),
            waits,
            tries,
            refused,
            wasted,
            peak: counts.peak.load(Ordering::SeqCst),
        })
    }

    /// The case at run limit `limit`.
    fn at(self, limit: usize) -> Self {
        Self { limit, ..self }
    }
}

impl Costs {
    /// One table row of `costs`, per completed entry, for a queue of
    /// `entries` entries.
    fn row(&self, entries: usize) -> String {
        let per = |count: usize| {
            let thousandths = count * 1000 / entries;
            format!("{}.{:03}", thousandths / 1000, thousandths % 1000)
        };
        format!(
            "{:>6} {:>6} {:>6} {:>6} {:>6} {:>6} {:>6} {:>6} {:>6} {:>6} {:>6} {:>6} {:>5}",
            per(self.calls),
            per(self.fires),
            per(self.heads),
            per(self.slices),
            per(self.rows),
            per(self.exists),
            per(self.records),
            per(self.removes),
            per(self.waits),
            per(self.tries),
            per(self.refused),
            per(self.wasted),
            self.peak,
        )
    }
}

/// Prints the cost of each completed entry for each case, at a run limit of
/// 1 and of the default. Then it prints the median time of each, from
/// alternating trials.
#[test]
#[ignore = "prints measurements; run it in an optimized build"]
fn reload_costs_per_entry() -> Result<()> {
    let counts = [Step::Count; 64];
    let deep = [Step::Count; 512];
    let mut head = counts;
    head[0] = Step::Heals(2);
    let mut late = counts;
    late[DEFAULT_RUN - 1] = Step::Heals(2);
    let mut early = counts;
    early[2] = Step::Heals(2);
    let case = |name, steps, permits, batch| Case {
        name,
        steps,
        limit: 1,
        permits,
        batch,
    };
    let cases = [
        case("shallow 8", &counts[..8], MANY, false),
        case("deep 64", &counts[..], MANY, false),
        case("deep 512", &deep, MANY, false),
        case("empty suffix", &counts[..1], MANY, false),
        case("head failure", &head, MANY, false),
        case("early cut", &early, MANY, false),
        case("late rerun", &late, MANY, true),
        case("1 permit", &counts, 1, false),
        case("2 permits", &counts, 2, false),
        case("8 permits", &counts, 8, false),
    ];

    writeln!(
        stdout(),
        "{:<13} {:>3} {:>6} {:>6} {:>6} {:>6} {:>6} {:>6} {:>6} {:>6} {:>6} {:>6} {:>6} {:>6} \
         {:>6} {:>5}",
        "case",
        "N",
        "calls",
        "fires",
        "heads",
        "slices",
        "rows",
        "exists",
        "record",
        "remove",
        "waits",
        "tries",
        "refuse",
        "wasted",
        "peak",
        ""
    )?;
    for case in cases {
        for limit in [1, DEFAULT_RUN] {
            let costs = paused(case.at(limit).drive())?;
            let row = costs.row(case.steps.len());
            writeln!(stdout(), "{:<13} {limit:>3} {row}", case.name)?;
        }
    }

    writeln!(
        stdout(),
        "\nmedian wall time per completed entry, {TRIALS} alternating trials"
    )?;
    for case in [cases[1], cases[2]] {
        let mut times = [Vec::new(), Vec::new()];
        for _ in 0..TRIALS {
            for (slot, limit) in [1, DEFAULT_RUN].into_iter().enumerate() {
                let start = Instant::now();
                paused(case.at(limit).drive())?;
                times[slot].push(start.elapsed());
            }
        }
        let entries = u32::try_from(case.steps.len())?;
        let [single, run] = times.map(|times| median(times) / entries);
        writeln!(
            stdout(),
            "{:<13} N=1 {single:>10.2?}  N={DEFAULT_RUN} {run:>10.2?}",
            case.name
        )?;
    }
    Ok(())
}

/// Prints the calls that repeated shorter attempts take. Message `i` of a
/// queue of `n` fails only at its attempt `n - i`, and the head at attempt
/// `n`, so each attempt fails at its last call. Each call holds a batch
/// object, so the leaf never discards a failed call.
#[test]
#[ignore = "prints measurements; run it in an optimized build"]
fn repeated_shorter_attempts() -> Result<()> {
    let extra = match env::var("PROSODY_COSTS_WORST") {
        Ok(limit) => Some(limit.parse::<usize>()?),
        Err(env::VarError::NotPresent) => None,
        Err(error) => return Err(error.into()),
    };
    let limits = (2..=8).chain([16, DEFAULT_RUN, 64]).chain(extra);

    writeln!(
        stdout(),
        "{:>4} {:>9} {:>9} {:>6} {:>6} {:>9} {:>9} {:>9}",
        "N",
        "calls",
        "expected",
        "fires",
        "slices",
        "rows",
        "tries",
        "time"
    )?;
    for n in limits {
        let mut steps = vec![Step::FailsAt(n); n];
        for (index, step) in steps.iter_mut().enumerate().skip(1) {
            *step = Step::FailsAt(n - index);
        }
        let case = Case {
            name: "worst",
            steps: &steps,
            limit: n,
            permits: MANY,
            batch: true,
        };
        let start = Instant::now();
        let costs = paused(case.drive())?;
        let time = start.elapsed();
        // The first fire: attempts of n, n - 1, ..., 1 calls, then the head
        // alone. The second fire: one run of the rest.
        let expected = n * (n + 1) / 2 + 1 + (n - 1);
        writeln!(
            stdout(),
            "{n:>4} {:>9} {expected:>9} {:>6} {:>6} {:>9} {:>9} {time:>9.2?}",
            costs.calls,
            costs.fires,
            costs.slices,
            costs.rows,
            costs.tries
        )?;
    }
    Ok(())
}

/// The median of `times`.
fn median(mut times: Vec<Duration>) -> Duration {
    times.sort_unstable();
    times[times.len() / 2]
}
