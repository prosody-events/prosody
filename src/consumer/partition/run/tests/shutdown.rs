//! A shutdown phase or a terminal error during a run.
//!
//! The leaf sends a phase at one call of a run of one key. A drain stops the
//! run after that call. A cancel during the promote abandons the run, so no
//! source commits. A terminal error abandons the run and alerts once for each
//! partition assignment.

use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use color_eyre::eyre::{Result, bail, ensure};
use quickcheck::QuickCheck;
use serde_json::Value;
use tokio::runtime::{Builder, Runtime};
use tokio::sync::watch;
use tokio::time::timeout;
use tracing::Level;
use uuid::Uuid;

use super::{COUNT, Event, IDENTITY, Leaf, Script, Stack, Step, events, tracker};
use crate::codec::JsonCodec;
use crate::consumer::middleware::deduplication::{
    DeduplicationHandler, DeduplicationStore, MemoryDeduplicationStore,
};
use crate::consumer::middleware::providers::LeafHandler;
use crate::consumer::middleware::tests::test_support::faults::retry;
use crate::consumer::partition::ShutdownPhase;
use crate::consumer::partition::dispatch::Services;
use crate::consumer::partition::keyed::{Gather, Runs, Unit};
use crate::consumer::partition::run::{Alerts, process_run};
use crate::error::ErrorCategory;
use crate::loader::MemoryLoader;
use crate::state::StateName;
use crate::state::descriptor::value_state;
use crate::state::manager::test_manager;
use crate::state::memory::{MemoryCellStore, MemoryCells};
use crate::state::registry::{CollectionDef, CollectionDefRegistry};
use crate::state::tests::cell_suite::{FailingCellStore, Poison};
use crate::tests::test_util::capture_events;
use crate::timers::test_support::setup_timer_manager;

/// A shutdown phase that the leaf sends at the start of call `at`.
#[derive(Clone)]
pub(super) struct Signal {
    pub(super) at: usize,
    pub(super) phase: ShutdownPhase,
    pub(super) shutdown: Arc<watch::Sender<ShutdownPhase>>,
}

/// What a signaled run left: the leaf's calls, the committed offset, and the
/// recorded dedup ids.
struct Signaled {
    calls: usize,
    watermark: Option<i64>,
    records: usize,
}

/// A drain at call `k` of a run stops the run after call `k`. The rest of the
/// run drops, as the key manager drops its queue.
#[test]
fn prop_drain_stops_a_run() {
    fn property(length: u8, at: u8) -> Result<bool> {
        let length = usize::from(length % 7 + 2);
        let at = usize::from(at) % length + 1;
        let signal = (at, ShutdownPhase::Draining);
        let ran = paused()?.block_on(signaled_run(
            length,
            Step::Count,
            signal,
            None,
            &Alerts::default(),
        ))?;
        ensure!(
            ran.calls == at,
            "a drain at call {at} ran {} calls",
            ran.calls
        );
        Ok(true)
    }
    QuickCheck::new().quickcheck(property as fn(u8, u8) -> Result<bool>);
}

/// A run whose promote shutdown stops commits no source and records no id.
/// The next owner rolls the stage back, so every message runs again.
#[test]
fn prop_shutdown_in_promote_commits_nothing() {
    fn property(length: u8) -> Result<bool> {
        let length = usize::from(length % 7 + 2);
        let poison = Poison::Collection(StateName::try_new(COUNT)?, ErrorCategory::Transient);
        let signal = (length, ShutdownPhase::Cancelling);
        let alerts = Alerts::default();
        let ran = paused()?.block_on(signaled_run(
            length,
            Step::Count,
            signal,
            Some(poison),
            &alerts,
        ))?;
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

/// A run that a terminal error abandons alerts once for each partition
/// assignment: the first abandon logs at error, and a later one at warn. An
/// abandon in a shutdown does not log.
#[test]
fn abandoned_run_alerts_once_per_partition() -> Result<()> {
    const ABORT: &str = "A retry cannot fix this error, so Prosody commits no later offsets";
    for (level, aborts) in [(Level::ERROR, 1), (Level::WARN, 2)] {
        for (phase, expected) in [
            (ShutdownPhase::Running, aborts),
            (ShutdownPhase::Cancelling, 0),
        ] {
            let (events, _guard) = capture_events(level);
            let alerts = Alerts::default();
            for _ in 0..2_u8 {
                let ran = paused()?.block_on(signaled_run(
                    2,
                    Step::Terminal,
                    (1, phase),
                    None,
                    &alerts,
                ))?;
                ensure!(ran.calls == 1, "{} calls ran", ran.calls);
                ensure!(
                    ran.watermark.is_none(),
                    "offset {:?} committed",
                    ran.watermark
                );
            }
            let count = events.count(ABORT);
            ensure!(
                count == expected,
                "{level}, {phase:?}: {count} alerts, expected {expected}"
            );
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

/// Processes one run of `length` messages of one key, each with `step`. The
/// leaf sends the phase of `signal` at the call that `signal` names, and the
/// cell store applies `poison`.
async fn signaled_run(
    length: usize,
    step: Step,
    (at, phase): (usize, ShutdownPhase),
    poison: Option<Poison>,
    alerts: &Alerts,
) -> Result<Signaled> {
    let cell =
        FailingCellStore::with_handle(MemoryCellStore::new(MemoryCells::new()), Arc::default());
    cell.set_poison(poison);
    let dedup = MemoryDeduplicationStore::new();
    let mut registry = CollectionDefRegistry::default();
    registry.register(&value_state::<JsonCodec>(COUNT), CollectionDef::new(None))?;
    let manager = test_manager(
        cell,
        dedup.clone(),
        Arc::new(registry),
        Uuid::new_v4(),
        (),
        MemoryLoader::<Value>::new(),
    );
    let (_stream, timers, shutdown) = setup_timer_manager().await?;
    let shutdown = Arc::new(shutdown);
    let shutdown_rx = shutdown.subscribe();

    let script = Script {
        messages: vec![(0, step); length],
        limit: length,
    };
    let leaf = Leaf {
        signal: Some(Signal {
            at,
            phase,
            shutdown: shutdown.clone(),
        }),
        ..Leaf::new(Arc::new(script.clone()))
    };
    let handler: Stack = retry(DeduplicationHandler {
        inner: LeafHandler::new(leaf.clone()),
        store: dedup.clone(),
    })?;
    let tracker = tracker(length);
    let (events, ids) = events(&script, &tracker).await?;
    let mut queue: VecDeque<Event> = events.into_iter().map(|(_, event)| event).collect();
    let Some(runs) = Runs::new(length) else {
        bail!("a run limit of {length} forms no run");
    };
    let Some(head) = queue.pop_front() else {
        bail!("the run has no head");
    };
    let Unit::Run(run) = runs.gather(head, &mut queue) else {
        bail!("the queue formed no run");
    };

    let services = Services {
        shutdown_rx: &shutdown_rx,
        timer_manager: &timers,
        state_manager: &manager,
    };
    timeout(
        Duration::from_secs(600),
        Box::pin(process_run(run, &handler, services, IDENTITY, alerts)),
    )
    .await?;

    let mut records = 0;
    for id in ids {
        records += usize::from(dedup.exists(id).await?);
    }
    shutdown.send_replace(ShutdownPhase::Cancelling);
    Ok(Signaled {
        calls: leaf.calls.load(Ordering::SeqCst),
        watermark: tracker.shutdown().await,
        records,
    })
}
