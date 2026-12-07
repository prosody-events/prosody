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
use serde_json::Value;
use tokio::sync::watch;
use tokio::time::{sleep, timeout};
use tracing::Level;
use uuid::Uuid;

use super::{COUNT, Leaf, POISON, Script, Step, drain, events, registry, stack, tracker};
use crate::consumer::middleware::deduplication::{DeduplicationStore, MemoryDeduplicationStore};
use crate::consumer::middleware::tests::test_support::{TestError, paused};
use crate::consumer::partition::ShutdownPhase;
use crate::consumer::partition::dispatch::Services;
use crate::consumer::partition::keyed::{Arrival, Runs};
use crate::error::ErrorCategory;
use crate::loader::MemoryLoader;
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
    pub(super) shutdown: Arc<watch::Sender<ShutdownPhase>>,
}

/// A dedup store that refuses each record with `refusal`, if it has one.
#[derive(Clone)]
struct Refusing {
    inner: MemoryDeduplicationStore,
    refusal: Option<ErrorCategory>,
}

/// What a signaled run left: the leaf's calls, the committed offset, the
/// recorded dedup ids, and whether a staged row remains.
struct Signaled {
    calls: usize,
    watermark: Option<i64>,
    records: usize,
    residue: bool,
}

impl DeduplicationStore for Refusing {
    type Error = TestError;

    async fn exists(&self, id: Uuid) -> Result<bool, TestError> {
        let Ok(found) = self.inner.exists(id).await;
        Ok(found)
    }

    async fn insert(&self, id: Uuid) -> Result<(), TestError> {
        if let Some(category) = self.refusal {
            return Err(TestError(category));
        }
        let Ok(()) = self.inner.insert(id).await;
        Ok(())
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
        let ran = paused(signaled_run(
            &steps,
            length,
            signal,
            Some(poison),
            None,
            None,
        ))?;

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
            (ran.watermark, ran.records) == (watermark, records),
            "{steps:?} drained at call {at}: offset {:?} and {} ids, expected {watermark:?} and \
             {records}",
            ran.watermark,
            ran.records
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
/// promote that landed, and only the record lets the sources commit.
#[test]
fn prop_shutdown_in_settle_commits_nothing() {
    fn property(length: u8, permanent: bool, record: bool) -> Result<()> {
        let length = usize::from(length % 7 + 2);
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
        let steps = vec![Step::Count; length];
        let ran = paused(signaled_run(
            &steps,
            length,
            None,
            poison,
            refusal,
            Some(OUTAGE),
        ))?;
        ensure!(ran.calls == length, "{} calls ran", ran.calls);
        ensure!(
            ran.watermark.is_none(),
            "offset {:?} committed",
            ran.watermark
        );
        ensure!(ran.records == 0, "{} ids recorded", ran.records);
        Ok(())
    }
    QuickCheck::new().quickcheck(property as fn(u8, bool, bool) -> Result<()>);
}

/// A run that a terminal error abandons shares the partition's message abort
/// alert with a single message: the first abort logs at error, and a later
/// one at warn. Three messages with a limit of 2 abort a run and then a single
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
                let steps = vec![Step::Terminal; length];
                let ran = paused(signaled_run(&steps, 2, Some((1, phase)), None, None, None))?;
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

/// Processes one message of one key for each of `steps`, in the runs of up
/// to `limit` that they form on one partition assignment. The leaf sends the
/// phase of a `signal` at the call that it names. The cell store applies
/// `poison`, and the dedup store refuses each record with `refusal`. After an
/// `outage`, the partition cancels.
async fn signaled_run(
    steps: &[Step],
    limit: usize,
    signal: Option<(usize, ShutdownPhase)>,
    poison: Option<Poison>,
    refusal: Option<ErrorCategory>,
    outage: Option<Duration>,
) -> Result<Signaled> {
    let raw = MemoryCellStore::new(MemoryCells::new());
    let cell = FailingCellStore::with_handle(raw.clone(), Arc::default());
    cell.set_poison(poison);
    let dedup = MemoryDeduplicationStore::new();
    let segment = Uuid::new_v4();
    let refusing = Refusing {
        inner: dedup.clone(),
        refusal,
    };
    let manager = test_manager(
        cell,
        refusing,
        registry()?,
        segment,
        (),
        MemoryLoader::<Value>::new(),
    );
    let (_stream, timers, shutdown) = setup_timer_manager().await?;
    let shutdown = Arc::new(shutdown);
    let shutdown_rx = shutdown.subscribe();

    let script = Script::one_key(steps, limit);
    let signal = signal.map(|(at, phase)| Signal {
        at,
        phase,
        shutdown: shutdown.clone(),
    });
    let leaf = Leaf::new(Arc::new(script.clone()), signal);
    let handler = stack(leaf.clone(), dedup.clone())?;
    let tracker = tracker(steps.len());
    let ([queue, ..], ids) = events(&script, &tracker).await?;

    let services = Services {
        shutdown_rx: &shutdown_rx,
        timer_manager: &timers,
        state_manager: &manager,
    };
    let process = drain(queue, Runs::new(limit), Arrival::Queued, &handler, services);
    let cancel = async {
        if let Some(outage) = outage {
            sleep(outage).await;
            shutdown.send_replace(ShutdownPhase::Cancelling);
        }
    };
    timeout(Duration::from_secs(600), async { join!(process, cancel) }).await?;

    let mut records = 0;
    for id in ids {
        records += usize::from(dedup.exists(id).await?);
    }
    let key = StateKey::new(segment, Arc::from("k0"));
    let mut residue = false;
    for name in [COUNT, POISON] {
        let name = StateName::try_new(name)?;
        let collection = CollectionId::new(key.clone(), StateType::Application, name);
        residue |= raw.marker_state(&collection).await?.staged.is_some();
    }
    shutdown.send_replace(ShutdownPhase::Cancelling);
    Ok(Signaled {
        calls: leaf.calls.load(Ordering::SeqCst),
        watermark: tracker.shutdown().await,
        records,
        residue,
    })
}
