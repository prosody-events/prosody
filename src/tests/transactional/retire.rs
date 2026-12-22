//! A batch that retires keeps the writer of the segment row until every
//! member retired. A later batch sends meanwhile, and decides only after
//! that. A stop during the retirement never clears the decision.
//!
//! Each test parks member A in its retirement after its Kafka commit.

use super::broker::Broker;
use super::dispatch::{Dispatch, EVENT, KEY, Setup, WINDOW};
use super::fixture::{GUARD, INDEX, LEDGER};
use super::oracle::Op;
use crate::decision::store::Pending;
use crate::test_util::TEST_RUNTIME;
use crate::timers::datetime::CompactDateTime;
use crate::timers::duration::CompactDuration;
use crate::tracing::init_test_logging;
use color_eyre::eyre::{Result, bail, ensure, eyre};
use serde_json::json;
use std::sync::Arc;
use tokio::select;
use tokio::time::timeout;

/// Batch B of another key sends while member A of batch A retires. Then A
/// stops before it retires. B never writes its decision: the gate of its
/// promotion never parks, and B ends after it found no writer.
#[test]
fn a_later_batch_decides_only_after_the_earlier_one_retired() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        let broker = Broker::default();
        let mut setup = Setup::new("tx_retire_later", broker.clone());
        // Member A changes only the ledger, so the gate parks only member B.
        setup.ops = vec![Op::Ledger(json!(1_i32))];
        setup.gated = &[INDEX];
        let mut dispatch = retiring(setup).await?;

        let enqueued = broker.enqueued();
        let ops = Arc::from([Op::Index("event".to_owned(), json!(1_i32))]);
        let (mut later, _) = dispatch.member("test-key-1", ops, EVENT + 1, None).await?;
        timeout(GUARD, enqueued)
            .await
            .map_err(|_| eyre!("batch B never sent while member A retired"))?;
        stop(&mut dispatch).await?;

        let gate = dispatch.gate(INDEX)?;
        let ended = async {
            select! {
                () = gate.entered() => None,
                ended = &mut later => Some(ended),
            }
        };
        let ended = timeout(GUARD, ended)
            .await
            .map_err(|_| eyre!("batch B neither decided nor ended after member A stopped"))?;
        let Some(ended) = ended else {
            bail!("batch B wrote its decision before member A retired");
        };
        ended?;
        Ok(())
    })
}

/// Member A stops while it retires. Its batch leaves the decision in the row
/// for the next owner. The next event of another key decides only after the
/// batch of A gave up the writer, so the row holds the decision of A when
/// that event ends.
#[test]
fn a_stop_during_retirement_keeps_the_decision() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        let broker = Broker::default();
        let mut dispatch = retiring(Setup::new("tx_retire_stop", broker)).await?;
        stop(&mut dispatch).await?;

        let (next, _) = dispatch.other("test-key-1", EVENT + 1, None).await?;
        timeout(GUARD, next)
            .await
            .map_err(|_| eyre!("the next event never finished"))??;
        let Pending::Decided(decision) = dispatch.pending().await? else {
            bail!("the stop of member A cleared its decision");
        };
        let keys: Vec<&str> = (decision.runs().iter()).map(|run| &*run.key).collect();
        ensure!(
            keys == [KEY],
            "the stop of member A cleared its decision: the row holds the runs of {keys:?}"
        );
        Ok(())
    })
}

/// B reaches its recovery deadline while A holds the writer. The partition
/// must stop before B aborts. Only A can publish and commit its source.
#[test]
fn a_batch_that_expires_while_it_waits_for_the_writer_aborts() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        let broker = Broker::default();
        let mut dispatch = retiring(Setup::new("tx_retire_expired", broker.clone())).await?;
        let coordinator = dispatch.coordinator.inner();
        let start = CompactDateTime::from(1_800_000_000_u32);
        coordinator.set_time(start);
        let key = "test-key-1";
        let (mut later, calls) = dispatch.other(key, EVENT + 1, None).await?;
        ensure!(
            timeout(GUARD, coordinator.ready(2)).await?,
            "B never requested the writer"
        );
        ensure!(dispatch.fixture.provisional(key, LEDGER).await? > 0);

        let held = broker.hold_aborts().await;
        let aborting = broker.aborting();
        coordinator.set_time(start.add_duration(CompactDuration::new(WINDOW))?);
        dispatch.seen.retiring().release();
        select! {
            started = timeout(GUARD, aborting) => started?,
            ended = &mut later => bail!("B finished without an abort: {ended:?}"),
        }
        ensure!(coordinator.stopped(), "B started its abort before the stop");
        ensure!(dispatch.decisions.writes() == 2, "B wrote a decision");
        let clearing = dispatch.decisions.clearing();
        clearing.arm(1);
        drop(held);

        timeout(GUARD, clearing.entered()).await?;
        clearing.release();
        timeout(GUARD, later).await??;
        dispatch.finished().await?;
        ensure!(broker.aborts() == 1 && broker.commits() == 1);
        ensure!(*calls.borrow() == 1, "B ran its handler again");
        ensure!(!dispatch.fixture.recorded(EVENT + 1).await?);
        for name in [LEDGER, INDEX] {
            ensure!(dispatch.fixture.provisional(key, name).await? == 0);
        }
        ensure!(dispatch.source().await == Some(0));
        Ok(())
    })
}

/// A cancellation before the writer is free must release B's producer
/// and capacity while A still holds the writer.
#[test]
fn a_cancelled_batch_releases_its_lease_before_the_writer_returns() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        let broker = Broker::default();
        let mut dispatch = retiring(Setup::new("tx_retire_cancel", broker.clone())).await?;
        let coordinator = dispatch.coordinator.inner();
        let (later, _) = dispatch.other("test-key-1", EVENT + 1, None).await?;
        ensure!(
            timeout(GUARD, coordinator.ready(2)).await?,
            "B never requested the writer"
        );
        let sends = coordinator.last_sends();
        later.abort();
        ensure!(later.await.is_err_and(|error| error.is_cancelled()));
        ensure!(
            timeout(GUARD, coordinator.transactions().idle())
                .await
                .is_ok_and(|idle| idle),
            "B kept its reservation until A retired"
        );
        ensure!(
            broker.aborts() == 1 && sends.strong_count() == 0,
            "B did not release its sends"
        );
        ensure!(
            dispatch.decisions.writes() == 2,
            "B wrote a decision before A retired"
        );
        dispatch.seen.retiring().release();
        dispatch.finished().await?;
        ensure!(broker.commits() == 1, "a cancelled batch committed");
        Ok(())
    })
}

/// Starts the event of `setup` as member A, and waits until A parks in its
/// retirement after its Kafka commit.
async fn retiring(setup: Setup<'_>) -> Result<Dispatch> {
    let begins = setup.broker.hold_begins().await;
    let dispatch = Dispatch::start(setup).await?;
    dispatch.seen.retiring().arm(1);
    drop(begins);
    timeout(GUARD, dispatch.seen.retiring().entered())
        .await
        .map_err(|_| eyre!("member A never reached its retirement"))?;
    ensure!(
        dispatch.coordinator.inner().last_sends().strong_count() == 0,
        "retirement kept the sends after Kafka committed"
    );
    Ok(dispatch)
}

/// Stops the dispatch of member A, as a shutdown does.
async fn stop(dispatch: &mut Dispatch) -> Result<()> {
    dispatch.handle.abort();
    ensure!(
        (&mut dispatch.handle)
            .await
            .is_err_and(|error| error.is_cancelled()),
        "member A finished while it retired"
    );
    Ok(())
}
