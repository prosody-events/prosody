//! The order of the steps of a published batch: staging overlaps the send,
//! a held delivery holds the whole batch, a clean stage records its event
//! only after Kafka commits, and the batch retires after its records and
//! before its source commits.

use super::broker::Broker;
use super::dispatch::{Dispatch, EVENT, Setup, sent};
use super::fixture::{GUARD, LEDGER};
use super::oracle::{State, expect};
use crate::state::StateName;
use crate::test_util::TEST_RUNTIME;
use crate::tracing::init_test_logging;
use color_eyre::eyre::{Result, ensure, eyre};
use tokio::time::timeout;

/// On one thread, the commit can resume only after the handler sends and returns.
#[tokio::test]
async fn a_send_waits_for_a_detached_state_commit() -> Result<()> {
    let mut setup = Setup::new("tx_order_detached", Broker::default());
    setup.detach_commit = Some(StateName::try_new(LEDGER)?);
    let after = expect([&setup.call()]);
    let dispatch = Dispatch::start(setup).await?;
    dispatch.published(&[sent()], &after).await
}

/// The prepare of a call sends its record while the stage of the call
/// waits. So staging overlaps the checkout and the delivery of the send.
#[test]
fn the_send_overlaps_the_stage() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        let broker = Broker::default();
        let mut setup = Setup::new("tx_order_overlap", broker.clone());
        setup.parked_stages = 1;
        let after = expect([&setup.call()]);
        let dispatch = Dispatch::start(setup).await?;

        let stage = dispatch.fixture.holds.clone();
        timeout(GUARD, stage.stage().entered())
            .await
            .map_err(|_| eyre!("the stage never reached its gate"))?;
        dispatch.prepared(1).await?;
        let sent_records = broker.sent().len();
        ensure!(
            broker.begins() == 1 && sent_records == 1,
            "{} transactions and {sent_records} records while the stage waits",
            broker.begins()
        );
        stage.stage().release();
        dispatch.published(&[sent()], &after).await
    })
}

/// A call with a clean stage records its event only after Kafka commits.
/// When the commit returns, the event has no dedup record. The commit runs on
/// a blocking thread, so a record that ran beside it would finish first.
#[test]
fn a_clean_stage_records_after_kafka_commits() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        let mut setup = Setup::new("tx_order_clean", Broker::default());
        setup.ops = Vec::new();
        let dispatch = Dispatch::start(setup).await?;
        let seen = dispatch.seen.clone();
        dispatch.published(&[sent()], &State::new()).await?;
        let recorded = seen.recorded_at_commit();
        ensure!(
            recorded == [false],
            "the event recorded before Kafka committed: {recorded:?}"
        );
        Ok(())
    })
}

/// A batch retires after Kafka commits and after its event records, and
/// before its source commits. At the clear of the segment row, the record is
/// visible, the event recorded, and the source uncommitted.
#[test]
fn a_batch_retires_between_its_records_and_its_source() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        let broker = Broker::default();
        let mut setup = Setup::new("tx_order_retire", broker.clone());
        setup.gated = &[LEDGER];
        let after = expect([&setup.call()]);
        let dispatch = Dispatch::start(setup).await?;

        // The gate holds the dispatch before its decision, so the clear gate
        // is armed before the retire.
        let gate = dispatch.gate(LEDGER)?;
        timeout(GUARD, gate.entered())
            .await
            .map_err(|_| eyre!("the promotion never reached its gate"))?;
        let clearing = dispatch.decisions.clone();
        clearing.clearing().arm(1);
        gate.release();
        timeout(GUARD, clearing.clearing().entered())
            .await
            .map_err(|_| eyre!("the batch never retired"))?;

        ensure!(
            broker.visible() == [sent()],
            "the batch retired before Kafka committed"
        );
        ensure!(
            dispatch.fixture.recorded(EVENT).await?,
            "the batch retired before its event recorded"
        );
        ensure!(
            dispatch.tracker.watermark().is_none(),
            "the source committed before the batch retired"
        );
        clearing.clearing().release();
        dispatch.published(&[sent()], &after).await
    })
}

/// A held delivery of member A holds its whole batch, while member B of
/// another key progresses: its handler ran, and its record arrived in the
/// transaction. No member settles, the batch writes no decision and requests
/// no commit, no record is visible, and no source commits. After the
/// delivery, both members publish once. A commit needs the lease that only a
/// complete send returns, so the type of the lease rules out an early publish.
#[test]
fn a_held_delivery_holds_its_batch() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        let broker = Broker::default();
        let begins = broker.hold_begins().await;
        broker.deliveries().arm(1);
        let setup = Setup::new("tx_order_delivery", broker.clone());
        let mut dispatch = Dispatch::start(setup).await?;
        dispatch.placed(1).await?;
        let (member, called) = dispatch.other("test-key-1", EVENT + 1, None).await?;
        dispatch.placed(2).await?;
        drop(begins);

        // The batch waits for the deliveries in member order, so the first
        // delivery that parks is the one of member A.
        timeout(GUARD, broker.deliveries().entered())
            .await
            .map_err(|_| eyre!("the delivery of member A never started"))?;
        let (calls, records) = (*called.borrow(), broker.sent().len());
        ensure!(
            calls == 1 && records == 2,
            "member B made {calls} handler calls, and {records} records arrived"
        );
        let settled = dispatch.handle.is_finished() || member.is_finished();
        ensure!(
            !settled
                && dispatch.decisions.writes() == 1
                && broker.commits() == 0
                && broker.visible().is_empty()
                && dispatch.tracker.watermark().is_none(),
            "the batch went on while the delivery of member A waited"
        );

        broker.deliveries().release();
        dispatch.finished().await?;
        timeout(GUARD, member)
            .await
            .map_err(|_| eyre!("member B never finished"))??;
        let calls = (*dispatch.calls.borrow(), *called.borrow());
        let visible = broker.visible().len();
        ensure!(
            calls == (1, 1) && broker.commits() == 1 && visible == 2,
            "{calls:?} handler calls made {} commits and {visible} visible records",
            broker.commits()
        );
        Ok(())
    })
}
