//! A crash at any gated step of a deferred reload or a reload run loses no
//! message and applies none twice. The gated steps are each [`Point`], each
//! stage and promote of the count, and a shutdown at each call.
//! `set_retry_count` and `delete_key` of the defer store have no gate yet
//! (#182).
//!
//! The first owner fires the retry timer of one key until its defer queue
//! drains. A run limit of 1 processes each fire as a single reload, and a
//! larger limit processes it as reload runs. The first owner stops at one
//! fault: a store step stalls, the leaf starts the shutdown of the partition,
//! or each stage or promote of the count fails `Terminal`. The owner must
//! reach that fault before its future drops, as at a crash. Then a new owner
//! takes the same cells, the same dedup records, the same defer queue, and the
//! same timer rows, and fires the timers until none remains. With a batch
//! object, a failed later call cannot be discarded, so its run runs again
//! shorter.

use std::sync::Arc;

use color_eyre::eyre::{Result, WrapErr, bail, ensure};
use quickcheck::{Arbitrary, Gen, QuickCheck};
use serde_json::{Value, json};
use strum::{EnumCount, VariantArray};
use tokio::sync::watch;

use super::shutdown::Signal;
use super::{COUNT, Script, Step};
use crate::batch::tests::probe::PLAIN;
use crate::consumer::middleware::tests::test_support::paused;
use crate::consumer::partition::ShutdownPhase;
use crate::error::ErrorCategory;
use crate::state::StateName;
use crate::state::tests::cell_suite::Poison;
use owner::{Transfer, census, transfer};
use store::{Gate, Point};

mod costs;
mod owner;
mod serve;
mod store;

/// The key whose queue the property drains.
const KEY: &str = "k0";

/// The rejections of a terminal poison. No owner reaches this many writes.
const REJECTIONS: u32 = u32::MAX;

/// What the call of one deferred message does.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Entry {
    /// Adds its index to the count.
    Counts,
    /// Adds its index to the count, and fails `Transient` on the first call
    /// of each owner.
    Heals,
    /// Adds its index to the count, then fails `Permanent`.
    Rejects,
    /// The loader cannot find the message.
    Missing,
}

/// Where the first owner stops.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Crash {
    /// The first owner drains the queue.
    Never,
    /// The first owner stalls at this occurrence of a store step, counted
    /// from 1.
    Stall(Point, usize),
    /// The leaf starts the shutdown of the partition at this call.
    Shutdown(usize),
    /// Every stage write of the count fails `Terminal`, during the call.
    Stage,
    /// Every promote of the count fails `Terminal`, after the retry timer.
    Promote,
}

/// The deferred messages of the key in offset order, the choice of the fault
/// of the first owner, and how many promotes of the count fail `Transient`
/// first. A fire runs at most `limit` calls, and the loader has `permits`
/// permits. With `batch`, each call holds its message in a batch object.
#[derive(Clone, Debug)]
struct ReloadTrace {
    entries: Vec<Entry>,
    fault: Choice,
    flaky: u8,
    limit: usize,
    permits: usize,
    batch: bool,
}

/// Selects a kind of fault, and then one occurrence of it, from the faults
/// that a clean first owner of the trace reaches.
#[derive(Clone, Copy, Debug)]
struct Choice {
    kind: usize,
    occurrence: usize,
}

/// What a clean first owner reached: the gate that counted its store steps,
/// its calls, and whether a call committed its write.
struct Census {
    gate: Arc<Gate>,
    calls: usize,
    writes: bool,
}

impl Entry {
    /// The first attempt of a healing message that succeeds.
    const HEALS_AT: usize = 2;

    /// What the leaf does at the call of this entry's message.
    fn step(self) -> Step {
        match self {
            Self::Counts | Self::Missing => Step::Count,
            Self::Heals => Step::Heals(Self::HEALS_AT),
            Self::Rejects => Step::Permanent,
        }
    }
}

impl Crash {
    /// The signal of the leaf that starts the shutdown of the partition.
    fn signal(self, shutdown: &Arc<watch::Sender<ShutdownPhase>>) -> Option<Signal> {
        let Self::Shutdown(at) = self else {
            return None;
        };
        Some(Signal {
            at,
            phase: ShutdownPhase::Cancelling,
            shutdown: shutdown.clone(),
        })
    }

    /// The fault of the count collection: the crash of a stage or a promote,
    /// or else `flaky` transient promote failures, if any.
    fn poison(self, flaky: u8) -> Result<Option<Poison>> {
        let count = StateName::try_new(COUNT)?;
        let (poison, limit) = match self {
            Self::Stage => (
                Poison::WriteProvisional(count, ErrorCategory::Terminal),
                REJECTIONS,
            ),
            Self::Promote => (
                Poison::Collection(count, ErrorCategory::Terminal),
                REJECTIONS,
            ),
            _ if flaky == 0 => return Ok(None),
            _ => (
                Poison::Collection(count, ErrorCategory::Transient),
                flaky.into(),
            ),
        };
        Ok(Some(Poison::Limited(Box::new(poison), limit)))
    }
}

impl Census {
    /// The faults that the first owner can reach, grouped by kind.
    /// `Crash::Never` is always a kind of its own.
    fn kinds(&self) -> Vec<Vec<Crash>> {
        let mut kinds = vec![vec![Crash::Never]];
        kinds.extend(Point::VARIANTS.iter().map(|&point| {
            (1..=self.gate.passed(point))
                .map(|occurrence| Crash::Stall(point, occurrence))
                .collect()
        }));
        kinds.push((1..=self.calls).map(Crash::Shutdown).collect());
        if self.writes {
            kinds.extend([vec![Crash::Stage], vec![Crash::Promote]]);
        }
        kinds.retain(|kind| !kind.is_empty());
        kinds
    }

    /// The fault that `choice` selects.
    fn select(&self, choice: Choice) -> Crash {
        let kinds = self.kinds();
        let kind = &kinds[choice.kind % kinds.len()];
        kind[choice.occurrence % kind.len()]
    }
}

impl Arbitrary for Entry {
    fn arbitrary(g: &mut Gen) -> Self {
        *g.choose(&[Self::Counts, Self::Heals, Self::Rejects, Self::Missing])
            .unwrap_or(&Self::Counts)
    }
}

impl Arbitrary for ReloadTrace {
    fn arbitrary(g: &mut Gen) -> Self {
        let entries: Vec<Entry> = (0..=usize::arbitrary(g) % 5)
            .map(|_| Entry::arbitrary(g))
            .collect();
        Self {
            entries,
            fault: Choice {
                kind: usize::arbitrary(g),
                occurrence: usize::arbitrary(g),
            },
            flaky: u8::arbitrary(g) % 3,
            limit: usize::arbitrary(g) % 5 + 1,
            permits: *g.choose(&[1, 2, 1000]).unwrap_or(&1000),
            batch: bool::arbitrary(g),
        }
    }

    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        let trace = self.clone();
        Box::new(
            self.entries
                .shrink()
                .filter(|entries| !entries.is_empty())
                .map(move |entries| Self {
                    entries,
                    ..trace.clone()
                }),
        )
    }
}

impl ReloadTrace {
    /// The script of the leaf of each owner.
    fn script(&self) -> Arc<Script> {
        let steps: Vec<Step> = self.entries.iter().copied().map(Entry::step).collect();
        Arc::new(Script {
            batch: self.batch.then_some(PLAIN),
            ..Script::one_key(&steps, 1)
        })
    }

    /// The most fires that an owner can need.
    fn bound(&self) -> usize {
        6 * self.entries.len() + 4
    }
}

/// After the new owner, the count lists each loaded message that succeeds,
/// once and in offset order. No queue entry and no retry timer remain, and
/// every loader permit is back. A commit hook gets a failure only for a
/// rejected message, and at most once. Each fire of both owners passes the
/// checks of [`Watch`], until the first owner reaches its fault.
///
/// This holds for each fault that a clean first owner reaches: a stall at
/// each occurrence of each [`Point`], a terminal stage or promote, and a
/// shutdown at any call. The first owner must reach the selected fault, or
/// finish when it has none. Any other stall fails the trace.
#[test]
fn prop_crashed_reload_applies_each_message_once() {
    QuickCheck::new()
        .quickcheck((|trace| paused(crash(trace)).map(drop)) as fn(ReloadTrace) -> Result<()>);
}

/// With a run limit of 3, one fire processes a queue of three messages.
#[test]
fn a_fire_runs_the_queue_of_its_key() -> Result<()> {
    let trace = ReloadTrace {
        entries: vec![Entry::Counts; 3],
        limit: 3,
        permits: 1000,
        ..pair(Entry::Counts)
    };
    let fires = paused(transfer(&trace, Crash::Never, Crash::Never))?.fires;
    ensure!(fires == Some(1), "the queue took {fires:?} fires");
    Ok(())
}

/// The first owner must reach its requested fault, and no other. Without a
/// fault, it drains the queue in two calls and two fires. The first owner
/// fails when it stalls at the first read of the queue with no requested
/// fault, or before its requested removal, stage, or promote. It also fails
/// when the requested shutdown is at a third call, which never runs.
#[test]
fn an_unreached_fault_fails() -> Result<()> {
    let trace = pair(Entry::Counts);
    let fires = paused(transfer(&trace, Crash::Never, Crash::Never))?.fires;
    ensure!(fires == Some(2), "the queue took {fires:?} fires");

    let read = Crash::Stall(Point::Read, 1);
    let cases = [
        (Crash::Never, read),
        (Crash::Stall(Point::Remove, 1), read),
        (Crash::Stage, read),
        (Crash::Promote, read),
        (Crash::Shutdown(3), Crash::Shutdown(3)),
    ];
    for (requested, injected) in cases {
        let error = match paused(transfer(&trace, requested, injected)) {
            Ok(transfer) => bail!(
                "{requested:?} passed with {injected:?} after {:?} fires",
                transfer.fires
            ),
            Err(error) => format!("{error:#}"),
        };
        let expected = format!("the first owner failed: the owner reached {requested:?}: false");
        ensure!(
            error.starts_with(&expected),
            "{requested:?} with {injected:?} failed with: {error}"
        );
    }
    Ok(())
}

/// A clean first owner of a message that counts and a message that the
/// handler rejects reaches every kind of fault, and each trace passes. A
/// shutdown at a call of the rejected message abandons that call, and the
/// new owner fails it.
#[test]
fn every_fault_is_reached() -> Result<()> {
    let trace = pair(Entry::Rejects);
    let kinds = paused(census(&trace))?.kinds();
    ensure!(
        kinds.len() == Point::COUNT + 4,
        "a clean first owner reaches only {kinds:?}"
    );
    let mut abandoned = Vec::new();
    for fault in kinds.into_iter().flatten() {
        let transfer = paused(transfer(&trace, fault, fault));
        let transfer = transfer.wrap_err_with(|| format!("the fault {fault:?} failed"))?;
        abandoned.extend(transfer.abandoned);
    }
    ensure!(
        abandoned.contains(&1),
        "no shutdown abandoned the rejected message: {abandoned:?}"
    );
    Ok(())
}

/// A message that counts, then a message of the `second` entry, in runs of
/// two, with one loader permit, no flaky promote, and no fault.
fn pair(second: Entry) -> ReloadTrace {
    ReloadTrace {
        entries: vec![Entry::Counts, second],
        fault: Choice {
            kind: 0,
            occurrence: 0,
        },
        flaky: 0,
        limit: 2,
        permits: 1,
        batch: false,
    }
}

/// Runs `trace` with the fault that its choice selects. The error of a
/// failed trace names the trace. Quickcheck prints no input when no shrink
/// of the trace fails.
async fn crash(trace: ReloadTrace) -> Result<Transfer> {
    let census = census(&trace).await;
    let fault = census
        .wrap_err_with(|| format!("the clean first owner of {trace:?} failed"))?
        .select(trace.fault);
    let transfer = transfer(&trace, fault, fault).await;
    transfer.wrap_err_with(|| format!("the first owner stopped at {fault:?} in {trace:?}"))
}

/// The count after every message processed once, in offset order: each
/// loaded message that succeeds adds its index.
fn model(entries: &[Entry]) -> Option<Value> {
    let counted: Vec<usize> = entries
        .iter()
        .enumerate()
        .filter(|(_, entry)| matches!(entry, Entry::Counts | Entry::Heals))
        .map(|(index, _)| index)
        .collect();
    (!counted.is_empty()).then(|| json!(counted))
}
