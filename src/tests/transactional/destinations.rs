//! A transactional send checks each destination topic once for the client.
//!
//! A failed check fails the attempt as `Transient` before any transaction
//! begins, so nothing publishes. A topic that passed its check costs no
//! later check.

use super::broker::Broker;
use super::dispatch::{Dispatch, EVENT, Setup, sent};
use super::fixture::GUARD;
use crate::test_util::TEST_RUNTIME;
use crate::tracing::init_test_logging;
use color_eyre::eyre::{Result, ensure, eyre};
use tokio::time::timeout;

/// While the check of the destination fails, each attempt fails before its
/// transaction begins, and retry runs it again. Once the check passes, the
/// event publishes its record once. A second event to the same topic
/// sends without a check.
///
/// Falsify: begin the transaction before the check, classify the check
/// error as `Permanent`, or skip the cache.
#[test]
fn a_destination_check_gates_the_first_send_only() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        let broker = Broker::default();
        broker.checker().fail(true);
        let setup = Setup::new("tx_destination_check", broker.clone());
        let mut dispatch = Dispatch::start(setup).await?;

        let mut checks = broker.checker().checks();
        timeout(GUARD, checks.wait_for(|checks| *checks >= 2))
            .await
            .map_err(|_| eyre!("retry never checked the destination again"))??;
        ensure!(
            broker.begins() == 0 && broker.visible().is_empty(),
            "a send began {} transactions while its destination check failed",
            broker.begins()
        );

        broker.checker().fail(false);
        dispatch.finished().await?;
        let passed = *checks.borrow();
        let again = dispatch.again(EVENT + 1).await?;
        timeout(GUARD, again)
            .await
            .map_err(|_| eyre!("the second event never finished"))??;
        ensure!(
            *checks.borrow() == passed,
            "the second send checked its verified destination again"
        );
        ensure!(
            broker.visible() == [sent(), sent()],
            "the broker shows {:?}",
            broker.visible()
        );
        Ok(())
    })
}
