//! A recovery that loses its partition. The recovering client also sends for
//! another partition on the same producers, and that transaction stays open.
//! The recovery loses the partition while it waits for the begin of its
//! resend, or after it saved the decision of its resend. Another client then
//! owns the partition and recovers the batch. The first client keeps its
//! producers, so its open transaction survives and commits last.

use super::super::broker::Broker;
use super::super::dispatch::{Dispatch, Setup, TOPIC};
use super::super::fixture::{INDEX, LEDGER};
use super::{Crash, Gated, VERSION, decided, recover, settled, stop_at};
use crate::consumer::partition::Assignment;
use crate::decision::limits::Limits;
use crate::loader::RawRecord;
use crate::producer::transaction::Ownership;
use crate::test_util::TEST_RUNTIME;
use crate::tracing::init_test_logging;
use color_eyre::eyre::{Result, bail, ensure, eyre};
use std::future::pending;
use std::num::NonZeroU16;
use std::slice::from_ref;

/// Where the recovering client loses the partition.
#[derive(Clone, Copy, Debug)]
enum Loss {
    /// While the resend waits for the begin of its transaction.
    Checkout,
    /// After the resend saved its decision, while its commit waits.
    Decided,
}

/// The first owner crashes after its decision. The next owner loses the
/// partition during its recovery. Its recovery stops, keeps the batch in the
/// row, and sends nothing after the loss. Its client still begins and
/// commits transactions for other partitions.
///
/// A third owner, on another client, then finishes the batch. The open
/// transaction of the second client commits after that. A reader sees the
/// original record once and then the other record, as after one
/// uninterrupted run, and the keyed state equals that run.
#[test]
fn a_lost_recovery_keeps_the_other_transactions_of_its_client() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        for loss in [Loss::Checkout, Loss::Decided] {
            lose(loss)
                .await
                .map_err(|error| eyre!("loss {loss:?}: {error:#}"))?;
        }
        Ok(())
    })
}

/// Runs the case of `loss`.
async fn lose(loss: Loss) -> Result<()> {
    let name = format!("tx_revoke_{loss:?}").to_lowercase();
    let broker = Broker::default();
    let setup = Setup {
        gated: &[LEDGER, INDEX],
        ..Setup::new(&name, broker.clone())
    };
    let call = setup.call();
    let mut dispatch = Dispatch::start(setup).await?;
    stop_at(&dispatch, Crash::Decided).await?;
    let client = broker.restarted();
    dispatch.handle.abort();
    drop((&mut dispatch.handle).await);

    // The recovering client has two producers. The other partition holds one
    // in an open transaction.
    let mut store = Gated::over(dispatch.decisions.clone(), Limits::DEFAULT);
    let producers = store.producers(&client, NonZeroU16::MIN.saturating_add(1))?;
    store.client = Some(producers.clone());
    let other = RawRecord {
        topic: TOPIC.into(),
        partition: 0,
        key: Some(Box::from(*b"other")),
        payload: Some(Box::from(*b"other")),
        headers: Vec::new(),
    };
    let requester = producers.requester(Assignment::default());
    let reserved = producers.reserve_raw(from_ref(&other)).await?;
    let open = requester.begin(reserved).await?;
    let open = (open.send(from_ref(&other), drop).await).map_err(|failed| failed.error)?;
    // Take the notice of each earlier begin, so the next notice is the resend.
    client.beginning().await;

    let saved = decided(&store, dispatch.segment).await?;
    let sent = client.sent().len();
    let held = match loss {
        Loss::Checkout => client.hold_begins().await,
        Loss::Decided => client.hold_commits().await,
    };
    let owner = store.owner.clone();
    let revoke = async {
        match loss {
            Loss::Checkout => client.beginning().await,
            Loss::Decided => client.committing().await,
        }
        owner.relinquish();
        drop(held);
        pending::<Result<()>>().await
    };
    let case = format!("{name}_lost");
    let Err(error) = recover(&dispatch, &client, &store, &case, VERSION, revoke).await else {
        bail!("the recovery finished after the client lost the partition");
    };
    let resent = client.sent().len() - sent;
    let expected = usize::from(matches!(loss, Loss::Decided));
    ensure!(
        resent == expected,
        "the lost recovery sent {resent} records, not {expected}"
    );
    ensure!(
        format!("{error:#}").contains("lost the partition"),
        "the lost recovery stopped with {error:#}"
    );
    let row = decided(&store, dispatch.segment).await?;
    ensure!(
        row.batch() == saved.batch(),
        "the lost recovery changed the batch"
    );

    // The client still serves its other partitions.
    let empty: [RawRecord; 0] = [];
    let later = producers.requester(Assignment::default());
    let lease = later.begin(producers.reserve_raw(&empty).await?).await?;
    lease.commit().await?;

    // Another client owns the partition now.
    let store = Gated::over(dispatch.decisions.clone(), Limits::DEFAULT);
    let never = pending::<Result<()>>();
    let case = format!("{name}_next");
    let next = client.joined();
    if recover(&dispatch, &next, &store, &case, VERSION, never)
        .await?
        .is_some()
    {
        bail!("the recovery of the next owner stopped");
    }
    open.commit().await?;

    let sent = broker.sent();
    let expected = [sent.get(..1).unwrap_or_default(), from_ref(&other)].concat();
    let committed = broker.committed();
    ensure!(
        committed == expected,
        "a reader sees {} records, not the original record and then the other record",
        committed.len()
    );
    settled(&dispatch, &call, &store).await
}
