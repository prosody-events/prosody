//! Recovery owns the event after a context commit loses its Kafka outcome.

use std::iter::once;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use color_eyre::eyre::{Result, bail, ensure};
use tokio::select;
use tokio::task::unconstrained;
use tokio::time::timeout;
use uuid::Uuid;

use super::super::leaf::{Script, Step};
use super::super::{drain, events, tracker};
use super::resume::resume;
use super::selected::{self, Decisions, check_commit_run};
use super::{Commit, GUARD, Leave, Plan, Publisher, Shared, Tally, filter};
use crate::consumer::middleware::deduplication::{DeduplicationStore, MemoryDeduplicationStore};
use crate::consumer::middleware::tests::test_support::faults::retry;
use crate::consumer::partition::keyed::Runs;
use crate::consumer::partition::{ShutdownPhase, Stop};
use crate::error::ErrorCategory;
use crate::state::manager::PartitionStateManager;
use crate::state::memory::{MemoryCellStore, MemoryCells};
use crate::timers::test_support::setup_timer_manager;

#[tokio::test]
async fn a_permanent_error_cannot_settle_a_detached_commit_that_needs_recovery() -> Result<()> {
    recover(
        Commit::Left(Leave::Commit(Err(ErrorCategory::Permanent))),
        1,
    )
    .await
}

#[tokio::test]
async fn an_ignored_commit_error_cannot_start_the_next_call_before_recovery() -> Result<()> {
    recover(Commit::Whole, 2).await
}

#[tokio::test]
async fn a_detached_commit_cannot_start_the_next_call_before_recovery() -> Result<()> {
    recover(Commit::Left(Leave::Commit(Ok(()))), 2).await
}

async fn recover(commit: Commit, length: usize) -> Result<()> {
    let script = Arc::new(Script::one_key(&[Step::Count; 2][..length], length));
    let first = tracker(length);
    let ([queue, ..], ids) = events(&script, &first).await?;
    let ids: Arc<[Uuid]> = ids.into();
    let tally = Tally::default();
    let cells = selected::cells(&MemoryCellStore::new(MemoryCells::new()), false)?;
    let dedup = MemoryDeduplicationStore::new();
    let segment = Uuid::new_v4();
    let decisions = Decisions::new(&cells, tally.decisions.clone()).await?;
    let broker = &tally.broker;
    let manager = selected::owner(&cells, dedup.clone(), segment, broker, decisions.clone())?;
    let (_stream, timers, shutdown) = setup_timer_manager().await?;
    let shared = Shared {
        timers,
        shutdown_rx: shutdown.subscribe(),
        stop: Stop::new("test-topic".into(), 0),
    };
    let publisher = Publisher {
        plan: Plan {
            at: 0,
            commit,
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
    let handler = retry(filter(publisher, dedup.clone()))?;

    let held = broker.hold_commits().await;
    let mut process = Box::pin(drain(
        queue,
        Runs::new(length),
        &handler,
        shared.services(&manager),
    ));
    let started = async {
        if matches!(commit, Commit::Left(Leave::Commit(_))) {
            tally.detached.notified().await;
        } else {
            broker.committing().await;
        }
    };
    // The detached handler signals in the poll that returns its result.
    // Poll the dispatch first so it can wait for the session permit.
    select! {
        biased;
        () = unconstrained(&mut process) => bail!("the dispatch ended before Kafka answered"),
        result = timeout(GUARD, started) => result?,
    }
    ensure!(broker.commits() == 1 && cells.promotions() == 1);
    let writes = cells.durable_writes();

    // The old producer now returns an unknown outcome for the held commit.
    let broker = broker.restarted();
    drop(held);
    timeout(GUARD, process).await?;
    check_abandonment(commit, &tally, &ids, &dedup, &decisions).await?;
    ensure!(
        cells.durable_writes() == writes,
        "the old owner staged again"
    );
    ensure!(
        timeout(GUARD, first.shutdown()).await?.is_none(),
        "the old owner committed the source"
    );
    // The next admission must observe the stopped coordinator.
    ensure!(!shared.services(&manager).recover().await);
    ensure!(shared.stop.is_set(), "the partition did not stop");

    broker.expire();
    let next = selected::owner(&cells, dedup.clone(), segment, &broker, decisions.clone())?;
    let shared = Shared {
        stop: Stop::new("test-topic".into(), 0),
        ..shared
    };
    timeout(GUARD, next.recover(&shared.timers)).await??;
    ensure!(decisions.saved().await?.is_none());
    ensure!(
        !dedup.exists(ids[0]).await?,
        "recovery recorded the first call"
    );
    tally.check(
        length,
        |index| {
            let first = usize::from(index == 0);
            (first, first)
        },
        |index| ids[index],
    )?;

    timeout(
        GUARD,
        resume(&script, &ids, &dedup, &handler, shared.services(&next)),
    )
    .await??;
    shutdown.send_replace(ShutdownPhase::Cancelling);
    check_redelivery(&tally, &ids)
}

async fn check_abandonment(
    commit: Commit,
    tally: &Tally,
    ids: &[Uuid],
    dedup: &MemoryDeduplicationStore,
    decisions: &Decisions,
) -> Result<()> {
    if commit == Commit::Whole {
        ensure!(
            matches!(
                tally.seen.lock().as_slice(),
                [seen] if seen.outcome == Err(Some(ErrorCategory::Transient))
            ),
            "the handler must receive a commit error"
        );
    }
    let called = tally.calls.lock().clone();
    ensure!(called == [0], "the old owner made the calls {called:?}");
    for id in ids {
        ensure!(
            !dedup.exists(*id).await?,
            "the old owner recorded a message"
        );
    }
    ensure!(
        !tally.applied.load(Ordering::SeqCst),
        "the old owner ran the commit hook"
    );
    tally.check(
        ids.len(),
        |index| (usize::from(index == 0), 0),
        |index| ids[index],
    )?;
    let Some(saved) = decisions.saved().await? else {
        bail!("the segment lost the decision");
    };
    let [run] = saved.runs() else {
        bail!("the decision must contain one run");
    };
    check_commit_run(run, ids, 0..0, 1)
}

fn check_redelivery(tally: &Tally, ids: &[Uuid]) -> Result<()> {
    let length = ids.len();
    let called = tally.calls.lock().clone();
    ensure!(
        called.iter().copied().eq(once(0).chain(0..length)),
        "the calls did not resume in source order: {called:?}"
    );
    ensure!(
        tally
            .published()
            .into_iter()
            .map(|(tag, _)| tag)
            .eq(once(0).chain(0..u8::try_from(length)?)),
        "the records did not publish in source order"
    );
    tally.check(
        length,
        |index| (1 + usize::from(index == 0), 1 + usize::from(index == 0)),
        |index| ids[index],
    )?;
    ensure!(
        tally.applied.load(Ordering::SeqCst),
        "the next owner omitted the commit hook"
    );
    Ok(())
}
