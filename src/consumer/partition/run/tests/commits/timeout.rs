//! A handler timeout during delivery splits a run only after Kafka aborts it.

use std::sync::Arc;
use std::time::Duration;

use color_eyre::eyre::{Result, bail, ensure};
use tokio::select;
use tokio::time::{pause, resume, sleep, timeout};
use uuid::Uuid;

use super::super::leaf::{Script, Step};
use super::super::{drain, events, tracker};
use super::selected::{self, Decisions};
use super::{Commit, GUARD, Plan, Publisher, Tally, filter};
use crate::consumer::middleware::deduplication::{DeduplicationHandler, MemoryDeduplicationStore};
use crate::consumer::middleware::tests::test_support::faults::retry;
use crate::consumer::middleware::timeout::{TimeoutConfiguration, TimeoutMiddleware};
use crate::consumer::middleware::{
    FallibleCloneProvider, FallibleHandlerProvider, HandlerMiddleware,
};
use crate::consumer::partition::Assignment;
use crate::consumer::partition::dispatch::Services;
use crate::consumer::partition::keyed::Runs;
use crate::consumer::startup::FlushBudget;
use crate::state::memory::{MemoryCellStore, MemoryCells};
use crate::timers::test_support::setup_timer_manager;

/// Both calls finish before the first delivery stalls. Keep the broker
/// abort open too. The first replay must wait for both operations.
#[tokio::test]
async fn a_split_waits_for_the_abort_of_a_timed_out_delivery() -> Result<()> {
    let script = Script::one_key(&[Step::Count; 2], 2);
    let offsets = tracker(2);
    let ([queue, ..], ids) = events(&script, &offsets).await?;
    let ids: Arc<[Uuid]> = ids.into();
    let tally = Tally::default();
    let broker = &tally.broker;
    let cells = selected::cells(&MemoryCellStore::new(MemoryCells::new()), false)?;
    let dedup = MemoryDeduplicationStore::new();
    let decisions = Decisions::new(&cells, tally.decisions.clone()).await?;
    let assignment = Assignment::default();
    let manager = decisions.owner(dedup.clone(), Uuid::new_v4(), broker, &assignment)?;
    let (_stream, timers, shutdown) = setup_timer_manager().await?;
    let services = Services {
        shutdown_rx: &shutdown.subscribe(),
        timer_manager: &timers,
        state_manager: &manager,
        assignment: &assignment,
    };

    let publisher = Publisher {
        plan: Plan {
            at: 2,
            commit: Commit::Whole,
            heals: 1,
            crash: false,
            overflows: false,
        },
        writes: true,
        reschedule: false,
        ids: ids.clone(),
        shapes: Arc::from([]),
        dedup: dedup.clone(),
        tally: tally.clone(),
    };
    let DeduplicationHandler { inner, store } = filter(publisher, dedup);
    let limit = Duration::from_secs(60);
    let config = TimeoutConfiguration {
        timeout: Some(limit),
    };
    let middleware = TimeoutMiddleware::new(&config, limit * 2)?;
    let provider = middleware.with_provider(FallibleCloneProvider::new(inner));
    let handler = retry(DeduplicationHandler {
        inner: provider.handler_for_partition("test-topic".into(), 0),
        store,
    })?;

    broker.deliveries().arm(1);
    let held = broker.hold_aborts().await;
    let mut run = Box::pin(drain(queue, Runs::new(2), &handler, services));
    select! {
        () = &mut run => bail!("the run ended before delivery"),
        result = timeout(GUARD, broker.deliveries().entered()) => result?,
    }
    ensure!(broker.sent().len() == 2 && *tally.calls.lock() == [0, 1]);

    // Simulate broker backpressure past the handler timeout and the phase
    // floor.
    pause();
    select! {
        biased;
        () = &mut run => bail!("the run ended during delivery"),
        () = sleep(limit + FlushBudget::DEFAULT.get()) => {}
    }
    resume();
    let aborting = broker.aborting();
    broker.deliveries().release();
    select! {
        biased;
        () = &mut run => bail!("the run ended before the abort"),
        result = timeout(GUARD, aborting) => result?,
    }
    ensure!(
        *tally.calls.lock() == [0, 1],
        "the run replayed a handler before its abort"
    );
    ensure!(tally.decisions.lock().is_empty() && offsets.watermark().is_none());
    drop(held);

    timeout(GUARD, run).await?;
    ensure!(broker.aborts() == 1 && broker.commits() == 2);
    ensure!(*tally.calls.lock() == [0, 1, 0, 1]);
    tally.check(2, |_| (2, 1), |index| ids[index])?;
    ensure!(offsets.shutdown().await == Some(1));
    Ok(())
}
