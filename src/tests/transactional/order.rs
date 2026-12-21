//! The order of the steps of a published batch: staging overlaps the send,
//! a clean stage records its event only after Kafka commits, and the batch
//! retires after its records and before its source commits.

use super::broker::Broker;
use super::dispatch::{Dispatch, EVENT, Setup, sent};
use super::fixture::{GUARD, LEDGER};
use super::oracle::{State, expect};
use crate::test_util::TEST_RUNTIME;
use crate::tracing::init_test_logging;
use color_eyre::eyre::{Result, ensure, eyre};
use tokio::time::timeout;

/// The prepare of a call sends its record while the stage of the call
/// waits. So staging overlaps the checkout and the delivery of the send.
#[test]
fn the_send_overlaps_the_stage() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        let broker = Broker::default();
        let mut setup = Setup::new("tx_order_overlap", broker.clone());
        setup.holds_stage = true;
        let after = expect([&setup.call()]);
        let dispatch = Dispatch::start(setup).await?;

        let stage = dispatch.fixture.holds.clone();
        timeout(GUARD, stage.stage().entered())
            .await
            .map_err(|_| eyre!("the stage never reached its gate"))?;
        timeout(GUARD, dispatch.seen.prepared())
            .await
            .map_err(|_| eyre!("the send waited for the stage"))?;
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
/// While the commit call waits to return, its record is visible and the
/// event has no dedup record.
#[test]
fn a_clean_stage_records_after_kafka_commits() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        let broker = Broker::default();
        let mut setup = Setup::new("tx_order_clean", broker.clone());
        setup.ops = Vec::new();
        let returns = broker.hold_returns().await;
        let dispatch = Dispatch::start(setup).await?;

        timeout(GUARD, broker.applied())
            .await
            .map_err(|_| eyre!("the commit never applied"))?;
        ensure!(
            !dispatch.fixture.recorded(EVENT).await?,
            "the event recorded before Kafka committed"
        );
        drop(returns);
        dispatch.published(&[sent()], &State::new()).await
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
