//! A shutdown phase or a terminal error during a run.
//!
//! The leaf sends a phase at one call of a run of one key. A drain stops the
//! run after that call. A cancel during the promote abandons the run, so no
//! source commits. A terminal error abandons the run, and a run and a single
//! message share one abort alert for each partition assignment. No case
//! leaves a staged row.

use std::collections::VecDeque;
use std::iter::repeat;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use color_eyre::eyre::{Result, bail, ensure};
use futures::join;
use quickcheck::QuickCheck;
use serde_json::Value;
use tokio::runtime::{Builder, Runtime};
use tokio::sync::watch;
use tokio::time::{sleep, timeout};
use tracing::Level;
use uuid::Uuid;

use super::{COUNT, Event, IDENTITY, Leaf, POISON, Script, Stack, Step, events, tracker};
use crate::codec::JsonCodec;
use crate::consumer::middleware::deduplication::{
    DeduplicationHandler, DeduplicationStore, MemoryDeduplicationStore,
};
use crate::consumer::middleware::providers::LeafHandler;
use crate::consumer::middleware::tests::test_support::faults::retry;
use crate::consumer::partition::ShutdownPhase;
use crate::consumer::partition::dispatch::{Services, process_event};
use crate::consumer::partition::keyed::{Arrival, Gather, Runs, Unit};
use crate::consumer::partition::run::{Alerts, process_run};
use crate::error::ErrorCategory;
use crate::loader::MemoryLoader;
use crate::otel::SpanRelation;
use crate::state::descriptor::value_state;
use crate::state::manager::test_manager;
use crate::state::memory::{MemoryCellStore, MemoryCells};
use crate::state::registry::{CollectionDef, CollectionDefRegistry};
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

/// What a signaled run left: the leaf's calls, the committed offset, the
/// recorded dedup ids, and whether a staged row remains.
struct Signaled {
    calls: usize,
    watermark: Option<i64>,
    records: usize,
    residue: bool,
}

/// A drain at call `k` of a run stops the run after call `k`. The calls that
/// ran settle as one attempt: their sources commit and their ids record. A
/// rejected stage of one call commits its source with no record. A rejected
/// stage of two or more calls splits the run, and the drain drops the
/// replays. The rest of the run drops, as the key manager drops its queue.
#[test]
fn prop_drain_stops_a_run() {
    fn property(kinds: Vec<u8>, at: u8) -> Result<bool> {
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
        let ran = paused()?.block_on(signaled_run(&steps, length, signal, Some(poison), None))?;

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
        Ok(true)
    }
    QuickCheck::new().quickcheck(property as fn(Vec<u8>, u8) -> Result<bool>);
}

/// A run whose promote shutdown stops commits no source and records no id.
/// The next owner rolls the stage back, so every message runs again.
#[test]
fn prop_shutdown_in_promote_commits_nothing() {
    fn property(length: u8) -> Result<bool> {
        let length = usize::from(length % 7 + 2);
        let poison = Poison::Collection(StateName::try_new(COUNT)?, ErrorCategory::Transient);
        let steps = vec![Step::Count; length];
        let ran = paused()?.block_on(signaled_run(
            &steps,
            length,
            None,
            Some(poison),
            Some(OUTAGE),
        ))?;
        ensure!(ran.calls == length, "{} calls ran", ran.calls);
        ensure!(
            ran.watermark.is_none(),
            "offset {:?} committed",
            ran.watermark
        );
        ensure!(ran.records == 0, "{} ids recorded", ran.records);
        Ok(true)
    }
    QuickCheck::new().quickcheck(property as fn(u8) -> Result<bool>);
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
                let ran =
                    paused()?.block_on(signaled_run(&steps, 2, Some((1, phase)), None, None))?;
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

/// A current-thread runtime with paused time.
fn paused() -> Result<Runtime> {
    Ok(Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()?)
}

/// Processes one message of one key for each of `steps`, in the runs of up
/// to `limit` that they form on one partition assignment. The leaf sends the
/// phase of a `signal` at the call that it names, and the cell store applies
/// `poison`. After an `outage`, the partition cancels.
async fn signaled_run(
    steps: &[Step],
    limit: usize,
    signal: Option<(usize, ShutdownPhase)>,
    poison: Option<Poison>,
    outage: Option<Duration>,
) -> Result<Signaled> {
    let raw = MemoryCellStore::new(MemoryCells::new());
    let cell = FailingCellStore::with_handle(raw.clone(), Arc::default());
    cell.set_poison(poison);
    let dedup = MemoryDeduplicationStore::new();
    let mut registry = CollectionDefRegistry::default();
    for name in [COUNT, POISON] {
        registry.register(&value_state::<JsonCodec>(name), CollectionDef::new(None))?;
    }
    let segment = Uuid::new_v4();
    let manager = test_manager(
        cell,
        dedup.clone(),
        Arc::new(registry),
        segment,
        (),
        MemoryLoader::<Value>::new(),
    );
    let (_stream, timers, shutdown) = setup_timer_manager().await?;
    let shutdown = Arc::new(shutdown);
    let shutdown_rx = shutdown.subscribe();

    let script = Script {
        messages: steps.iter().map(|&step| (0, step)).collect(),
        limit,
        heals: 0,
    };
    let signal = signal.map(|(at, phase)| Signal {
        at,
        phase,
        shutdown: shutdown.clone(),
    });
    let leaf = Leaf::new(Arc::new(script.clone()), signal);
    let handler: Stack = retry(DeduplicationHandler {
        inner: LeafHandler::new(leaf.clone()),
        store: dedup.clone(),
    })?;
    let tracker = tracker(steps.len());
    let (events, ids) = events(&script, &tracker).await?;
    let mut queue: VecDeque<Event> = events.into_iter().map(|(_, event)| event).collect();
    let Some(runs) = Runs::new(limit) else {
        bail!("a run limit of {limit} forms no run");
    };

    let services = Services {
        shutdown_rx: &shutdown_rx,
        timer_manager: &timers,
        state_manager: &manager,
    };
    let alerts = Alerts::default();
    let process = async {
        while let Some(head) = queue.pop_front() {
            match runs.gather(head, &mut queue) {
                Unit::Run(run) => {
                    Box::pin(process_run(run, &handler, services, IDENTITY, &alerts)).await;
                }
                Unit::One(event) => {
                    let (arrival, relation) = (Arrival::Queued, SpanRelation::default());
                    let event =
                        process_event(event, arrival, &handler, services, IDENTITY, relation);
                    Box::pin(event).await;
                }
            }
        }
    };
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
