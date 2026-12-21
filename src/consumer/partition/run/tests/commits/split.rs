//! A rejected stage splits a run on a partition that sends transactionally.

use std::sync::Arc;

use color_eyre::eyre::{Result, ensure};
use serde_json::Value;
use uuid::Uuid;

use super::super::leaf::{Script, Step};
use super::super::{COUNT, drain, events, registry, tracker};
use super::selected::{Decisions, WINDOW, row};
use super::{Commit, Plan, Publisher, SENDS, Tally, filter};
use crate::consumer::middleware::deduplication::MemoryDeduplicationStore;
use crate::consumer::middleware::tests::test_support::faults::retry;
use crate::consumer::middleware::tests::test_support::paused;
use crate::consumer::partition::Stop;
use crate::consumer::partition::dispatch::Services;
use crate::consumer::partition::keyed::Runs;
use crate::decision::limits::Limits;
use crate::error::ErrorCategory;
use crate::loader::MemoryLoader;
use crate::state::StateName;
use crate::state::manager::transactional_test_manager;
use crate::state::memory::{MemoryCellStore, MemoryCells};
use crate::state::tests::cell_suite::{FailingCellStore, Poison};
use crate::tests::transactional::broker::{Owner, coordinator};
use crate::tests::transactional::probes::Watched;
use crate::timers::test_support::setup_timer_manager;

/// The messages of the run.
const LENGTH: usize = 2;

/// A run of two messages whose stage the store rejects once. The rejection
/// fails the end of the run, so the run splits. The split awaits the abort of
/// the open transaction of the run. Each message then processes alone and
/// publishes its record once.
#[test]
fn a_split_run_awaits_the_abort_of_its_transaction() -> Result<()> {
    paused(split_run())
}

async fn split_run() -> Result<()> {
    let raw = MemoryCellStore::new(MemoryCells::new());
    let cell = FailingCellStore::with_handle(raw.clone(), Arc::default());
    let rejected = Poison::WriteProvisional(StateName::try_new(COUNT)?, ErrorCategory::Permanent);
    cell.set_poison(Some(Poison::Limited(Box::new(rejected), 1)));
    let dedup = MemoryDeduplicationStore::new();
    let segment = Uuid::new_v4();
    let script = Arc::new(Script::one_key(&[Step::Count; LENGTH], LENGTH));
    let tracker = tracker(LENGTH);
    let ([queue, ..], ids) = events(&script, &tracker).await?;
    let ids: Arc<[Uuid]> = Arc::from(ids);

    // No call commits, so every record publishes at the end of an attempt.
    let tally = Tally::default();
    let publisher = Publisher {
        plan: Plan {
            at: LENGTH,
            commit: Commit::Whole,
            heals: 1,
            crash: false,
        },
        ids: ids.clone(),
        dedup: dedup.clone(),
        tally: tally.clone(),
    };
    let decisions = Decisions::new(&raw, segment, tally.decisions.clone()).await?;
    let owner = Owner::default();
    let coordinator = coordinator(
        &tally.broker,
        owner,
        decisions,
        row(),
        SENDS,
        WINDOW,
        Limits::DEFAULT,
    );
    let coordinator = Watched::new(coordinator.await?);
    let seen = coordinator.seen();
    let loader = MemoryLoader::<Value>::new();
    let manager = transactional_test_manager(
        cell,
        dedup.clone(),
        registry()?,
        segment,
        (),
        loader,
        coordinator,
    );

    let (_stream, timers, shutdown) = setup_timer_manager().await?;
    let shutdown_rx = shutdown.subscribe();
    let services = Services {
        shutdown_rx: &shutdown_rx,
        timer_manager: &timers,
        state_manager: &manager,
        stop: &Stop::new("test-topic".into(), 0),
    };
    let handler = retry(filter(publisher, dedup.clone()))?;
    drain(queue, Runs::new(LENGTH), &handler, services).await;

    let aborts = seen.aborts();
    ensure!(aborts == 1, "the split awaited {aborts} aborts, not one");
    tally.check(LENGTH, |_| (2, 1), |index| ids[index])?;
    let last = i64::try_from(LENGTH)? - 1;
    ensure!(
        tracker.shutdown().await == Some(last),
        "an offset never committed"
    );
    Ok(())
}
