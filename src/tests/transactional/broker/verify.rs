//! The destination check of the broker.

use super::Broker;
use crate::Topic;
use crate::coordinator::DestinationError;
use crate::decision::limits::Limits;
use crate::producer::transaction::{TransactionConfiguration, Transactions};
use crate::test_util::TEST_RUNTIME;
use color_eyre::eyre::{Result, ensure};
use std::num::NonZeroU16;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::sync::watch;

/// The destination checks that the broker answered.
#[derive(Default)]
pub(super) struct Verify {
    /// While set, each check fails.
    failing: AtomicBool,
    /// Counts each check, so a test can wait for one.
    checks: watch::Sender<usize>,
}

impl Verify {
    /// Counts one check of `topic`, and fails it while checks fail.
    pub(super) fn check(&self, topic: Topic) -> Result<(), DestinationError> {
        self.checks.send_modify(|checks| *checks += 1);
        if self.failing.load(Ordering::SeqCst) {
            return Err(DestinationError::Bytes(topic));
        }
        Ok(())
    }
}

impl Broker {
    /// Makes each later destination check fail while `failing` is set.
    pub(in crate::tests::transactional) fn fail_checks(&self, failing: bool) {
        self.log.verify.failing.store(failing, Ordering::SeqCst);
    }

    /// The destination checks so far.
    pub(in crate::tests::transactional) fn checks(&self) -> watch::Receiver<usize> {
        self.log.verify.checks.subscribe()
    }
}

/// Each verify of a client asks its factory again, so recovery checks a
/// destination afresh. The client returns the error of a failed check.
///
/// Falsify: skip the factory, or drop its error.
#[test]
fn each_verify_checks_the_destination_again() -> Result<()> {
    TEST_RUNTIME.block_on(async {
        let broker = Broker::default();
        let config = TransactionConfiguration {
            max_concurrent_transactions: NonZeroU16::MIN,
            timeout: Duration::from_secs(10),
            capacity: Limits::DEFAULT.queue(),
        };
        let transactions = Transactions::new(broker.clone(), config)?;
        let topic = Topic::from("destination");
        let window = Duration::from_hours(1);

        transactions.verify(topic, window).await?;
        transactions.verify(topic, window).await?;
        broker.fail_checks(true);
        let failed = transactions.verify(topic, window).await;
        let checks = *broker.checks().borrow();
        ensure!(
            checks == 3 && matches!(failed, Err(DestinationError::Bytes(_))),
            "{checks} checks, and the failed check returned {failed:?}"
        );
        Ok(())
    })
}
