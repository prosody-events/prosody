//! One handler call with more records than the grouping target. The call
//! stays intact: one decision and one Kafka transaction, or no publication
//! at all.

use super::broker::{Broker, Seen};
use super::dispatch::{Dispatch, Setup, TAG, TOPIC};
use super::fixture::{GUARD, INDEX, LEDGER};
use super::handler::Keys;
use super::oracle::{State, expect};
use crate::decision::limits::{Budget, Limits, TRANSACTION};
use crate::decision::store::Pending;
use crate::test_util::TEST_RUNTIME;
use crate::tracing::init_test_logging;
use color_eyre::eyre::{Result, bail, ensure, eyre};
use tokio::select;
use tokio::time::timeout;

/// The records of the call above the grouping target.
const LARGE: usize = 2_000;

/// A call of [`LARGE`] records, each with its own key, under a call limit
/// above it. Its decision holds every output in one run, and it publishes
/// through one transaction after both promotions. No record goes to the
/// ordinary outbox.
#[test]
fn a_large_call_publishes_as_one_batch() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        let broker = Broker::default();
        let mut setup = Setup::new("tx_large_call", broker.clone());
        setup.limits = Limits::new(Budget {
            records: 2 * TRANSACTION.records,
            bytes: TRANSACTION.bytes,
        })?;
        setup.sends = LARGE;
        setup.keys = Keys::Index;
        setup.gated = &[LEDGER, INDEX];
        let after = expect([&setup.call()]);
        let dispatch = Dispatch::start(setup).await?;

        let gates = [dispatch.gate(LEDGER)?, dispatch.gate(INDEX)?];
        for gate in &gates {
            timeout(GUARD, gate.entered())
                .await
                .map_err(|_| eyre!("a promotion never reached its gate"))?;
        }
        let Pending::Decided(decision) = dispatch.pending().await? else {
            bail!("no decision is saved while the promotions wait");
        };
        let outputs: Vec<usize> = decision
            .runs()
            .iter()
            .map(|run| run.outputs.len())
            .collect();
        ensure!(outputs == [LARGE], "the decision has outputs {outputs:?}");
        let before: State = after.keys().map(|field| (field.clone(), None)).collect();
        dispatch.hidden(&before, "while both gates hold").await?;
        for gate in &gates {
            gate.release();
        }

        let (seen, decisions, outbox) = (
            dispatch.seen.clone(),
            dispatch.decisions.clone(),
            dispatch.outbox.clone(),
        );
        dispatch.published(&keyed(LARGE), &after).await?;
        ensure!(
            seen.prepares() == 1 && broker.begins() == 1 && decisions.writes() == 3,
            "{} prepares, {} transactions and {} row writes",
            seen.prepares(),
            broker.begins(),
            decisions.writes()
        );
        ensure!(outbox.flushes().is_empty(), "the outbox sent a record");
        Ok(())
    })
}

/// The handler calls that show a retry of the key.
const RETRIES: usize = 3;

/// A call over its call limit, in records or in bytes, fails `Transient` at
/// the send that breaks the limit. Its prepare never runs, so it reserves no
/// capacity and begins no transaction. The key retries with backoff. While
/// the limit holds, no decision is written, nothing publishes or promotes,
/// and the source does not commit.
///
/// A call whose records fit, but whose key makes its decision exceed the
/// byte limit, fails `Transient` at its prepare. The prepare sizes the
/// decision before it reserves capacity, so it also reserves nothing and
/// begins no transaction.
#[test]
fn a_call_over_its_limits_retries_before_any_reservation() -> Result<()> {
    init_test_logging();
    let records: fn(&mut Setup) = |setup| {
        setup.sends = TRANSACTION.records + 1;
        setup.keys = Keys::Index;
    };
    let bytes: fn(&mut Setup) = |setup| {
        setup.sends = TRANSACTION.records / 2;
        setup.keys = Keys::State;
        setup.key = "k".repeat(TRANSACTION.bytes / (TRANSACTION.records / 4));
    };
    let decision: fn(&mut Setup) = |setup| {
        setup.sends = TRANSACTION.records;
        setup.keys = Keys::Index;
        setup.key = "k".repeat(40 * 1024);
    };
    TEST_RUNTIME.block_on(async {
        let cases = [
            ("tx_large_records", records, false),
            ("tx_large_bytes", bytes, false),
            ("tx_large_metadata", decision, true),
        ];
        for (name, over, prepares) in cases {
            let mut setup = Setup::new(name, Broker::default());
            over(&mut setup);
            let after = expect([&setup.call()]);
            let mut dispatch = Dispatch::start(setup).await?;
            let mut called = dispatch.calls.clone();
            let retried = async {
                select! {
                    biased;
                    _ = called.wait_for(|calls| *calls >= RETRIES) => Ok(()),
                    _ = &mut dispatch.handle => bail!("{name}: the call settled without a retry"),
                }
            };
            timeout(GUARD, retried)
                .await
                .map_err(|_| eyre!("{name}: the key did not retry"))??;

            unpublished(&dispatch, &after, 0).await?;
            let ran = dispatch.seen.prepares();
            ensure!((ran > 0) == prepares, "{name}: the call ran {ran} prepares");
            let reserved = dispatch.coordinator.inner().transactions().reservations();
            ensure!(
                reserved == 0,
                "{name}: the call made {reserved} reservations"
            );
            let aborts = dispatch.broker.aborts();
            ensure!(
                aborts == 0,
                "{name}: the call aborted {aborts} transactions"
            );
            ensure!(
                dispatch.tracker.watermark().is_none(),
                "{name}: the source committed"
            );
            dispatch.handle.abort();
        }
        Ok(())
    })
}

/// The records of a call of `count` sends with their own keys.
fn keyed(count: usize) -> Vec<Seen> {
    (0..count)
        .map(|index| {
            (
                TOPIC.into(),
                index.to_string().into(),
                Some(Box::new([TAG]) as Box<[u8]>),
            )
        })
        .collect()
}

/// Checks that the event of `dispatch` published nothing after `begins`
/// transactions: no commit request, no record, no decision write, no
/// promotion of `after`, and no ordinary send.
async fn unpublished(dispatch: &Dispatch, after: &State, begins: usize) -> Result<()> {
    let broker = &dispatch.broker;
    ensure!(
        broker.begins() == begins && broker.commits() == 0 && broker.visible().is_empty(),
        "{} transactions and {} commit requests",
        broker.begins(),
        broker.commits()
    );
    ensure!(
        dispatch.decisions.writes() == 1,
        "the call wrote a decision"
    );
    let committed = dispatch.fixture.committed(after.keys()).await?;
    ensure!(
        committed.values().all(Option::is_none),
        "the call promoted {committed:?}"
    );
    ensure!(
        dispatch.outbox.flushes().is_empty(),
        "the call fell back to the ordinary outbox"
    );
    Ok(())
}
