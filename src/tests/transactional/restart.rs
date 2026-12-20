//! A partition restart with a durable decision.
//!
//! The first owner runs one real handler call, which changes two collections
//! and sends one record. It saves the decision of its batch, and then
//! crashes at one point of the publish. The next owner keeps the durable
//! memory stores and the broker, and recovers the batch before any dispatch.
//!
//! The next owner has another source system and another partitioner. So a
//! resend that builds its record again from the current owner sends other
//! bytes or uses another partition, and the test sees it.
//!
//! After recovery, the result equals one uninterrupted run: the committed
//! state of the call, exactly one visible copy of the original record, the
//! dedup id of the event, an idle row, and one handler call.

use super::broker::{Broker, Owner, Proofs};
use super::fixture::{GUARD, INDEX, LEDGER};
use super::oracle::expect;
use super::publish::{Dispatch, EVENT, call};
use crate::decision::limits::CLIENT;
use crate::decision::store::{DecisionWriter, Pending};
use crate::producer::transaction::{TransactionConfiguration, Transactions};
use crate::recovery::{Keyed, Recovery};
use crate::test_util::TEST_RUNTIME;
use crate::timers::test_support::setup_timer_manager;
use crate::tracing::init_test_logging;
use color_eyre::eyre::{Result, bail, ensure, eyre};
use futures::future::join;
use std::num::NonZeroU16;
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::timeout;

/// The dedup version of both owners.
const VERSION: &str = "v1";

/// Where the first owner crashes.
#[derive(Clone, Copy, Debug)]
enum Crash {
    /// After the decision, while both promotions wait at their gates.
    Decided,
    /// After the promotion of the ledger, while the index waits.
    OnePromoted,
    /// After both promotions, while the commit waits.
    Promoted,
    /// After Kafka applied the commit, before the commit returned.
    Committed,
}

impl Crash {
    /// Whether the transaction of the first owner stays open after the crash.
    fn open(self) -> bool {
        !matches!(self, Self::Committed)
    }
}

/// A crash after the decision, at each point of the publish, leaves a batch
/// that the next owner finishes before any dispatch. A transaction that the
/// crash left open gives an unresolved proof, and the row keeps its decision
/// until Kafka aborts the transaction.
#[test]
fn a_restart_finishes_a_decided_batch() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        for crash in [
            Crash::Decided,
            Crash::OnePromoted,
            Crash::Promoted,
            Crash::Committed,
        ] {
            restart(crash)
                .await
                .map_err(|error| eyre!("crash {crash:?}: {error:#}"))?;
        }
        Ok(())
    })
}

/// Runs the first owner until `crash`, and then recovers the batch as the
/// next owner.
async fn restart(crash: Crash) -> Result<()> {
    let name = format!("tx_restart_{crash:?}").to_lowercase();
    let broker = Broker::default();
    let gated: &[&str] = match crash {
        Crash::Decided | Crash::OnePromoted => &[LEDGER, INDEX],
        Crash::Promoted | Crash::Committed => &[],
    };
    let commits = match crash {
        Crash::Promoted => Some(broker.hold_commits().await),
        Crash::Committed => Some(broker.hold_returns().await),
        Crash::Decided | Crash::OnePromoted => None,
    };
    let dispatch = Dispatch::start(&name, broker.clone(), gated, false).await?;
    stop_at(&dispatch, crash).await?;

    // The crash: the producers of the first owner die, and its task stops.
    let next = broker.restarted();
    dispatch.handle.abort();
    drop(dispatch.handle.await);
    drop(commits);

    let restarted = dispatch.fixture.restarted(&format!("{name}_next"))?;
    let (_timers, timers, _shutdown) = setup_timer_manager().await?;
    let config = TransactionConfiguration {
        max_concurrent_transactions: NonZeroU16::MIN,
        timeout: Duration::from_secs(10),
        capacity: CLIENT,
    };
    let transactions = Transactions::new(next.clone(), config)?;
    let recovery = Recovery {
        transactions: &transactions,
        owner: Owner,
        prover: &next,
        version: VERSION,
        keyed: Keyed {
            cell: &restarted.cell,
            registry: restarted.registry,
            segment: restarted.segment,
            dedup: restarted.dedup,
            timers: &timers,
        },
    };

    let mut proofs = next.proofs();
    let expiry = async {
        if crash.open() {
            wait_unresolved(&mut proofs).await?;
            let (_, pending) =
                DecisionWriter::open(dispatch.decisions.clone(), dispatch.segment).await?;
            ensure!(
                matches!(pending, Pending::Decided(_)),
                "the row lost its decision after an unresolved proof"
            );
            next.expire();
        }
        Ok(())
    };
    let recover = recovery.recover(dispatch.decisions.clone(), dispatch.segment);
    let (recovered, expired) = timeout(GUARD, join(recover, expiry))
        .await
        .map_err(|_| eyre!("recovery never finished"))?;
    expired?;
    recovered?;

    let state = expect([&call()]);
    let committed = dispatch.fixture.committed(state.keys()).await?;
    ensure!(
        committed == state,
        "the committed state is {committed:?}, not {state:?}"
    );
    let sent = broker.sent();
    let Some(original) = sent.first() else {
        bail!("the first owner sent no record");
    };
    ensure!(
        broker.committed() == [original.clone()],
        "a reader sees {:?}, not the one original record {original:?}",
        broker.committed()
    );
    ensure!(
        dispatch.fixture.recorded(EVENT).await?,
        "the event has no dedup record"
    );
    let (_, pending) = DecisionWriter::open(dispatch.decisions, dispatch.segment).await?;
    ensure!(pending == Pending::Idle, "the batch did not retire");
    let calls = *dispatch.calls.borrow();
    ensure!(calls == 1, "the handler ran {calls} times");
    Ok(())
}

/// Waits until the first owner reaches `crash`.
async fn stop_at(dispatch: &Dispatch, crash: Crash) -> Result<()> {
    let broker = &dispatch.broker;
    let reached = async {
        match crash {
            Crash::Decided => {
                dispatch.gate(LEDGER)?.entered().await;
                dispatch.gate(INDEX)?.entered().await;
            }
            Crash::OnePromoted => {
                let (ledger, index) = (dispatch.gate(LEDGER)?, dispatch.gate(INDEX)?);
                ledger.entered().await;
                index.entered().await;
                let landed = dispatch.fixture.holds.commit_provisional();
                landed.arm(1);
                ledger.release();
                landed.entered().await;
                landed.release();
            }
            Crash::Promoted => broker.committing().await,
            Crash::Committed => broker.applied().await,
        }
        Ok::<_, color_eyre::Report>(())
    };
    timeout(GUARD, reached)
        .await
        .map_err(|_| eyre!("the first owner never reached the crash point"))?
}

/// Waits for the first unresolved proof.
async fn wait_unresolved(proofs: &mut watch::Receiver<Proofs>) -> Result<()> {
    proofs
        .wait_for(|proofs| proofs.unresolved > 0)
        .await
        .map_err(|_| eyre!("the broker stopped"))?;
    Ok(())
}
