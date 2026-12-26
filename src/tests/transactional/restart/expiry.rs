//! An assignment that ends while its batch cannot finish: its Kafka
//! transaction expired before the promotions ended, or the store is down.

use super::super::broker::Broker;
use super::super::dispatch::{Dispatch, EVENT, Setup};
use super::super::fixture::{GUARD, INDEX};
use super::super::oracle::expect;
use super::{Gated, VERSION, recover, visible_once};
use crate::decision::limits::Limits;
use crate::decision::store::Pending;
use crate::producer::transaction::Ownership;
use crate::test_util::TEST_RUNTIME;
use crate::tracing::init_test_logging;
use color_eyre::eyre::{Result, ensure};
use std::future::pending;
use tokio::time::timeout;

/// The store holds one promotion until Kafka aborts the transaction and
/// fences its producer. When the store answers, the failed commit ends the
/// assignment. The next assignment then publishes the batch once, without
/// another handler call.
///
/// Falsify: keep the assignment after a failed commit, or commit the source.
#[test]
fn an_expired_transaction_ends_the_assignment_and_recovers() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        let name = "tx_restart_expiry";
        let broker = Broker::default();
        let setup = Setup {
            gated: &[INDEX],
            ..Setup::new(name, broker.clone())
        };
        let state = expect([&setup.call()]);
        let mut dispatch = Dispatch::start(setup).await?;
        let promotion = dispatch.gate(INDEX)?;
        timeout(GUARD, promotion.entered()).await?;
        ensure!(
            dispatch.owner.owned(),
            "the slow store ended the assignment"
        );

        let next = broker.restarted();
        next.expire();
        promotion.release();
        timeout(GUARD, dispatch.owner.revoked()).await?;
        dispatch.abandoned().await?;
        ensure!(next.committed().is_empty(), "an expired batch is visible");

        let store = Gated::over(dispatch.decisions.clone(), Limits::DEFAULT);
        let never = pending::<Result<()>>();
        recover(&dispatch, &next, &store, name, VERSION, never).await?;
        visible_once(&next, 1)?;
        let committed = dispatch.fixture.committed(state.keys()).await?;
        ensure!(
            committed == state,
            "the state is {committed:?}, not {state:?}"
        );
        ensure!(dispatch.fixture.recorded(EVENT).await?, "no dedup record");
        let calls = *dispatch.calls.borrow();
        ensure!(calls == 1, "the handler ran {calls} times");
        Ok(())
    })
}

/// The assignment ends while Kafka fenced the producer, the store is down and
/// the batch has no decision. The event ends, and its source stays
/// uncommitted, so Kafka delivers it again. No record is visible, and the row
/// holds no batch.
///
/// Falsify: repeat the decision write after the assignment ends.
#[test]
fn a_shutdown_ends_an_undecided_batch_during_an_outage() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        let broker = Broker::default();
        let begins = broker.hold_begins().await;
        let mut dispatch = Dispatch::start(Setup::new("tx_shutdown_down", broker.clone())).await?;
        dispatch.decisions.set_down(true);
        drop(begins);
        timeout(GUARD, dispatch.decisions.refused()).await?;
        broker.restarted().expire();

        dispatch.owner.relinquish();
        dispatch.finished().await?;
        ensure!(broker.visible().is_empty(), "an undecided batch is visible");
        ensure!(
            dispatch.tracker.watermark().is_none(),
            "the source committed"
        );
        ensure!(
            !dispatch.fixture.recorded(EVENT).await?,
            "the event recorded"
        );
        dispatch.decisions.set_down(false);
        ensure!(
            dispatch.pending().await? == Pending::Idle,
            "the row holds a batch"
        );
        Ok(())
    })
}
