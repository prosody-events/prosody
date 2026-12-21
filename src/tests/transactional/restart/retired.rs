//! A restart while the row keeps the decision of a batch that retired.
//!
//! A batch that retires while a later batch of the partition runs leaves its
//! decision in the row. The next decision replaces it, or the last batch
//! task clears it. A crash before either leaves the retired decision to the
//! next owner.

use super::super::broker::Broker;
use super::super::dispatch::{Dispatch, EVENT, Setup};
use super::super::fixture::GUARD;
use super::owner::{Gated, recover};
use super::{VERSION, settled, visible_once};
use crate::decision::store::Pending;
use crate::test_util::TEST_RUNTIME;
use crate::tracing::init_test_logging;
use color_eyre::eyre::{Result, bail, ensure, eyre};
use std::future::pending;
use std::sync::atomic::Ordering;
use tokio::time::timeout;

/// Batch A of one key retires while batch B of another key waits for the
/// stage of its member, so the row keeps the decision of A. The client then
/// crashes before B decides. The next owner proves that A committed, clears
/// the row with one write, and sends no second copy. The state, the dedup id
/// and the handler calls of A equal one uninterrupted run.
#[test]
fn a_restart_finishes_a_retired_batch() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        let name = "tx_restart_retired";
        let broker = Broker::default();
        let commits = broker.hold_commits().await;
        let setup = Setup::new(name, broker.clone());
        let (call, limits) = (setup.call(), setup.limits);
        let mut dispatch = Dispatch::start(setup).await?;
        timeout(GUARD, broker.committing())
            .await
            .map_err(|_| eyre!("batch A never reached its commit"))?;

        // B joins the next batch, and the stage of its member waits.
        dispatch.fixture.holds.stage().arm(1);
        let (mut later, _) = dispatch.other("later", EVENT + 1, None).await?;
        dispatch.placed(2).await?;
        drop(commits);
        dispatch.finished().await?;
        let Pending::Decided(decision) = dispatch.pending().await? else {
            bail!("batch A cleared the row while batch B ran");
        };
        ensure!(
            decision.runs().len() == 1,
            "the row holds {} runs, not the run of A",
            decision.runs().len()
        );

        // The crash: the producers of the first owner die, and the call of B
        // stops. The task of B then ends last, so its clear parks and never
        // lands.
        let owner = broker.restarted();
        let clearing = dispatch.decisions.clearing();
        clearing.arm(1);
        later.abort();
        drop((&mut later).await);
        timeout(GUARD, clearing.entered())
            .await
            .map_err(|_| eyre!("the last batch task never cleared the row"))?;

        let store = Gated::over(dispatch.decisions.clone(), limits);
        let (next, never) = (format!("{name}_2"), pending::<Result<()>>());
        let stopped = recover(&dispatch, &owner, &store, &next, VERSION, never);
        if stopped.await?.is_some() {
            bail!("the recovery stopped");
        }
        visible_once(&broker, 1)?;
        let writes = store.writes.load(Ordering::SeqCst);
        ensure!(
            writes == 1,
            "the recovery wrote the row {writes} times, not once"
        );
        settled(&dispatch, &call, &store).await?;
        clearing.release();
        Ok(())
    })
}
