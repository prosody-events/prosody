//! A shutdown phase or a terminal error during a run.
//!
//! The leaf sends a phase at one call of a run of one key. A drain stops the
//! run after that call. A cancel during the promote or the dedup record
//! abandons the run, so no source commits. A terminal error abandons the
//! run, and a run and a single message share one abort alert for each
//! partition assignment. No case leaves a staged row.

use std::iter::repeat;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use color_eyre::eyre::{Result, ensure};
use futures::join;
use quickcheck::QuickCheck;
use serde_json::{Value, from_value};
use tokio::time::{sleep, timeout};
use tracing::Level;
use uuid::Uuid;

use super::leaf::Read;
use super::queue::one_run;
use super::{COUNT, IDENTITY, Leaf, POISON, Script, Step, drain, events, registry, stack, tracker};
use crate::consumer::middleware::deduplication::DeduplicationStore;
use crate::consumer::middleware::tests::test_support::{
    FlakyMarkerDedup, committed_json_value, paused,
};
use crate::consumer::partition::Assignment;
use crate::consumer::partition::ShutdownPhase;
use crate::consumer::partition::dispatch::Services;
use crate::consumer::partition::keyed::Runs;
use crate::consumer::partition::run::process_run;
use crate::error::{ErrorCategory, RetryAlert};
use crate::loader::MemoryLoader;
use crate::producer::transaction::Ownership;
use crate::state::manager::test_manager;
use crate::state::memory::{MemoryCellStore, MemoryCells};
use crate::state::store::CellStore;
use crate::state::tests::cell_suite::{FailingCellStore, Poison};
use crate::state::{CollectionId, StateKey, StateName, StateType};
use crate::tests::test_util::capture_events;
use crate::timers::test_support::setup_timer_manager;

/// How long the store rejects a promote before the partition cancels.
const OUTAGE: Duration = Duration::from_secs(10);

/// A shutdown phase that the leaf sends at the start of call `at`.
#[derive(Clone)]
pub(super) struct Signal {
    pub(super) at: usize,
    pub(super) phase: ShutdownPhase,
    pub(super) shutdown: Assignment,
}

/// What a signaled run left: the leaf's calls and apply hooks, the
/// committed offset, whether each message has a dedup record, the stored
/// count of the key, and whether a staged row remains.
pub(super) struct Signaled {
    pub(super) calls: usize,
    pub(super) hooks: usize,
    pub(super) watermark: Option<i64>,
    pub(super) recorded: Vec<bool>,
    pub(super) count: Read,
    pub(super) residue: bool,
}

impl Signaled {
    /// The count of messages with a dedup record.
    pub(super) fn records(&self) -> usize {
        self.recorded.iter().filter(|&&recorded| recorded).count()
    }
}

/// A drain at call `k` of a run stops the run after call `k`. The calls that
/// ran settle as one attempt: their sources commit and their ids record. A
/// rejected stage of one call commits its source with no record. A rejected
/// stage of two or more calls splits the run, and the drain drops the
/// replays. The rest of the run drops, as the key manager drops its queue.
#[test]
fn prop_drain_stops_a_run() {
    fn property(kinds: Vec<u8>, at: u8) -> Result<()> {
        const STEPS: [Step; 3] = [Step::Count, Step::Pass, Step::Poison];
        let length = kinds.len().clamp(2, 8);
        let steps: Vec<Step> = kinds
            .into_iter()
            .chain(repeat(0))
            .take(length)
            .map(|kind| STEPS[usize::from(kind) % 3])
            .collect();
        let at = usize::from(at) % length + 1;
        let poison =
            Poison::WriteProvisional(StateName::try_new(POISON)?, ErrorCategory::Permanent);
        let signal = Some((at, ShutdownPhase::Draining));
        let script = Script::one_key(&steps, length);
        let run = signaled_run(&script, signal, Some(poison), None, None);
        let ran = paused(run)?;

        let rejected = steps[..at].contains(&Step::Poison);
        let (watermark, records) = match (rejected, at) {
            (true, 2..) => (None, 0),
            (true, _) => (Some(0), 0),
            (false, _) => (Some(i64::try_from(at)? - 1), at),
        };
        ensure!(
            ran.calls == at,
            "a drain at call {at} ran {} calls",
            ran.calls
        );
        ensure!(
            (ran.watermark, ran.records()) == (watermark, records),
            "{steps:?} drained at call {at}: offset {:?} and {} ids, expected {watermark:?} and \
             {records}",
            ran.watermark,
            ran.records()
        );
        ensure!(
            !ran.residue,
            "{steps:?} drained at call {at} left a staged row"
        );
        Ok(())
    }
    QuickCheck::new().quickcheck(property as fn(Vec<u8>, u8) -> Result<()>);
}

/// A run whose promote or dedup record shutdown stops commits no source and
/// records no id. The store fails the step with a transient error or a
/// rejection, and both repeat until shutdown. The record comes after a
/// promote that succeeded, and only the record lets the sources commit.
///
/// With `failed`, a later call fails `Permanent`, and the leaf discards it.
/// The calls before it then settle, and shutdown stops that settle. Each
/// call still gets one apply hook, the discarded call too.
#[test]
fn prop_shutdown_in_settle_commits_nothing() {
    fn property(length: u8, permanent: bool, record: bool, failed: Option<u8>) -> Result<()> {
        let length = usize::from(length % 7 + 2);
        let failed = failed.map(|at| 1 + usize::from(at) % (length - 1));
        let category = if permanent {
            ErrorCategory::Permanent
        } else {
            ErrorCategory::Transient
        };
        let (poison, refusal) = if record {
            (None, Some(category))
        } else {
            let count = StateName::try_new(COUNT)?;
            (Some(Poison::Collection(count, category)), None)
        };
        let mut steps = vec![Step::Count; length];
        if let Some(at) = failed {
            steps[at] = Step::Permanent;
        }
        let script = Script::one_key(&steps, length);
        let run = signaled_run(&script, None, poison, refusal, Some(OUTAGE));
        let ran = paused(run)?;
        let calls = failed.map_or(length, |at| at + 1);
        ensure!(ran.calls == calls, "{steps:?}: {} calls ran", ran.calls);
        ensure!(
            ran.hooks == ran.calls,
            "{steps:?}: {} calls got {} apply hooks",
            ran.calls,
            ran.hooks
        );
        ensure!(
            ran.watermark.is_none(),
            "offset {:?} committed",
            ran.watermark
        );
        ensure!(ran.records() == 0, "{} ids recorded", ran.records());
        Ok(())
    }
    QuickCheck::new().quickcheck(property as fn(u8, bool, bool, Option<u8>) -> Result<()>);
}

/// A run that a terminal error abandons shares the partition's message abort
/// alert with a single message. The first abort logs at error. A later abort
/// logs at warn. Three messages with a limit of 2 abort a run and then a single
/// message. Four abort two runs. An abort in a shutdown does not log.
#[test]
fn abandoned_run_alerts_once_per_partition() -> Result<()> {
    const ABORT: &str = "A retry cannot fix this error, so Prosody commits no later offsets";
    for length in [3, 4] {
        for (level, aborts) in [(Level::ERROR, 1), (Level::WARN, 2)] {
            for (phase, expected) in [
                (ShutdownPhase::Running, aborts),
                (ShutdownPhase::Cancelling, 0),
            ] {
                let (events, _guard) = capture_events(level);
                let script = Script::one_key(&vec![Step::Terminal; length], 2);
                let ran = paused(signaled_run(&script, Some((1, phase)), None, None, None))?;
                ensure!(
                    ran.watermark.is_none(),
                    "offset {:?} committed",
                    ran.watermark
                );
                let count = events.count(ABORT);
                ensure!(
                    count == expected,
                    "{length} messages, {level}, {phase:?}: {count} alerts, expected {expected}"
                );
                if phase == ShutdownPhase::Running {
                    ensure!(ran.calls == 2, "{} calls ran", ran.calls);
                }
            }
        }
    }
    Ok(())
}

/// Processes the messages of `script`, all of key 0, in the runs that they
/// form on one partition assignment. The leaf sends the phase of a `signal`
/// at the call that it names. The cell store applies `poison`, and the dedup
/// store refuses each record with `refusal`. After an `outage`, the
/// partition cancels.
pub(super) async fn signaled_run(
    script: &Script,
    signal: Option<(usize, ShutdownPhase)>,
    poison: Option<Poison>,
    refusal: Option<ErrorCategory>,
    outage: Option<Duration>,
) -> Result<Signaled> {
    let raw = MemoryCellStore::new(MemoryCells::new());
    let cell = FailingCellStore::with_handle(raw.clone(), Arc::default());
    cell.set_poison(poison);
    let dedup = refusal.map_or_else(
        || FlakyMarkerDedup::new(0, ErrorCategory::Transient),
        |category| FlakyMarkerDedup::new(usize::MAX, category),
    );
    let segment = Uuid::new_v4();
    let manager = test_manager(
        cell,
        dedup.clone(),
        registry()?,
        segment,
        (),
        MemoryLoader::<Value>::new(),
    );
    let (_stream, timers, shutdown) = setup_timer_manager().await?;

    let signal = signal.map(|(at, phase)| Signal {
        at,
        phase,
        shutdown: shutdown.clone(),
    });
    let leaf = Leaf::new(Arc::new(script.clone()), signal);
    let handler = stack(leaf.clone(), dedup.clone())?;
    let tracker = tracker(script.messages.len());
    let ([queue, ..], ids) = events(script, &tracker).await?;

    let services = Services {
        timer_manager: &timers,
        state_manager: &manager,
        assignment: &shutdown,
    };
    let process = drain(queue, Runs::new(script.limit), &handler, services);
    let cancel = async {
        if let Some(outage) = outage {
            sleep(outage).await;
            shutdown.advance(ShutdownPhase::Cancelling);
        }
    };
    timeout(Duration::from_secs(600), async { join!(process, cancel) }).await?;

    let mut recorded = Vec::with_capacity(ids.len());
    for id in ids {
        recorded.push(dedup.exists(id).await?);
    }
    let key = StateKey::new(segment, Arc::from("k0"));
    let count = committed_json_value(&raw, key.clone(), COUNT).await?;
    let count = count.map(from_value).transpose()?.unwrap_or_default();
    let mut residue = false;
    for name in [COUNT, POISON] {
        let name = StateName::try_new(name)?;
        let collection = CollectionId::new(key.clone(), StateType::Application, name);
        residue |= raw.marker_state(&collection).await?.staged.is_some();
    }
    shutdown.advance(ShutdownPhase::Cancelling);
    Ok(Signaled {
        calls: leaf.calls.load(Ordering::SeqCst),
        hooks: leaf.hooks.load(Ordering::SeqCst),
        watermark: tracker.shutdown().await,
        recorded,
        count,
        residue,
    })
}

/// An event or a run that dispatches after its assignment ended calls no
/// handler and commits no source, because an earlier event of the key can
/// still wait for recovery.
///
/// Falsify: admit the event or the run without a check of the assignment.
#[test]
fn an_ended_assignment_calls_no_handler() -> Result<()> {
    paused(async {
        for runs in [false, true] {
            let length = 2;
            let dedup = FlakyMarkerDedup::new(0, ErrorCategory::Transient);
            let manager = test_manager(
                MemoryCellStore::new(MemoryCells::new()),
                dedup.clone(),
                registry()?,
                Uuid::new_v4(),
                (),
                MemoryLoader::<Value>::new(),
            );
            let (_stream, timers, shutdown) = setup_timer_manager().await?;
            let script = Script::one_key(&vec![Step::Count; length], length);
            let leaf = Leaf::new(Arc::new(script.clone()), None);
            let handler = stack(leaf.clone(), dedup)?;
            let tracker = tracker(length);
            let ([queue, ..], _) = events(&script, &tracker).await?;
            let services = Services {
                timer_manager: &timers,
                state_manager: &manager,
                assignment: &shutdown,
            };
            shutdown.relinquish();
            if runs {
                let (run, alert) = (one_run(queue, length)?, RetryAlert::default());
                Box::pin(process_run(run, &handler, services, IDENTITY, &alert)).await;
            } else {
                drain(queue, None, &handler, services).await;
            }
            let calls = leaf.calls.load(Ordering::SeqCst);
            ensure!(calls == 0, "runs {runs}: the handler ran {calls} times");
            let watermark = tracker.shutdown().await;
            ensure!(watermark.is_none(), "runs {runs}: committed {watermark:?}");
            shutdown.advance(ShutdownPhase::Cancelling);
        }
        Ok(())
    })
}
