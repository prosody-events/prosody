//! The order in which the output and the promotions of one batch become
//! visible.
//!
//! One call updates two `ReadCommitted` collections and sends one record. A
//! gate parks the promotion of each collection before it reaches the store.
//! The test releases the gates one at a time and reads the committed state
//! and the output at each step. The last collection changes either cells or
//! only a section clear.
//!
//! The Staged row of each collection lists every collection of the stage. A
//! reader accepts the staged cells of the index once the Committed row of the
//! ledger certifies that Staged row. So the whole stage is visible after the
//! first promotion, while the index promotion still waits.
//!
//! Today the leaf publishes held sends before settlement promotes. So the
//! output is visible while both gates hold, and the test asserts that order.
//! Transactional sends reverse it: the output must stay hidden until the last
//! gate releases.

use super::fixture::{Fixture, GUARD, INDEX, LEDGER, Output};
use super::oracle::{Call, Field, Op, Outcome, expect};
use crate::error::RetryAlert;
use crate::state::StateName;
use crate::state::cell::Values;
use crate::state::store::CellStore;
use crate::state_reader::CommittedCellSource;
use crate::test_util::TEST_RUNTIME;
use crate::tracing::init_test_logging;
use color_eyre::eyre::{Result, ensure, eyre};
use serde_json::json;
use std::collections::BTreeMap;
use tokio::spawn;
use tokio::time::timeout;

/// The change of the last collection that the event promotes.
#[derive(Clone, Copy, Debug)]
enum Last {
    /// The index gets a new entry.
    Cells,
    /// The index gets only a section clear.
    Clear,
}

/// Each collection promotes on its own gate, and the committed state changes
/// one collection at a time. Today the output is visible before either
/// promotion starts.
#[test]
fn promotions_pass_their_gates_one_at_a_time() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        let memory = Fixture::memory("tx_visibility_memory")?;
        gates(&memory).await?;
        let cassandra = Fixture::cassandra("tx_visibility_cassandra").await?;
        gates(&cassandra).await
    })
}

/// Runs each shape of the last collection on `fixture`. Deletes the output
/// topic on every path.
async fn gates<S, R>(fixture: &Fixture<S, R>) -> Result<()>
where
    S: CellStore,
    R: CommittedCellSource<Values>,
{
    let output = Output::open().await?;
    let mut outcome = Ok(());
    for last in [Last::Cells, Last::Clear] {
        outcome = gated(fixture, &output, last).await;
        if outcome.is_err() {
            break;
        }
    }
    output.close().await?;
    outcome
}

/// Commits a seed call, then promotes one event through both gates for a key
/// of its own. The index promotes last, with the change of `last`.
async fn gated<S, R>(fixture: &Fixture<S, R>, output: &Output, last: Last) -> Result<()>
where
    S: CellStore,
    R: CommittedCellSource<Values>,
{
    let key = format!("{last:?}");
    let seed = Call {
        key: key.clone(),
        ops: vec![
            Op::Ledger(json!(0_i32)),
            Op::Index("seed".to_owned(), json!(0_i32)),
        ],
    };
    let change = match last {
        Last::Cells => Op::Index("event".to_owned(), json!(1_i32)),
        Last::Clear => Op::ClearIndex,
    };
    let payload = json!({ "key": key, "event": 1_i32 });
    let event = Call {
        key: key.clone(),
        ops: vec![Op::Ledger(json!(1_i32)), change, Op::Send(Some(payload))],
    };
    let before = expect([&seed]);
    let after = expect([&seed, &event]);

    fixture.commit(&seed, 1).await?;
    let staged = fixture.stage(&event, 2).await?;
    output.publish(&event).await?;

    let ledger = fixture.holds.promotion(&StateName::try_new(LEDGER)?);
    let index = fixture.holds.promotion(&StateName::try_new(INDEX)?);
    ledger.arm(1);
    index.arm(1);
    let promote = spawn(async move { staged.promote(&RetryAlert::default(), || false).await });
    for (name, gate) in [(LEDGER, &ledger), (INDEX, &index)] {
        timeout(GUARD, gate.entered())
            .await
            .map_err(|_| eyre!("the promotion of {name} never reached its gate"))?;
    }

    ensure_state(fixture, &after, &before.state, "before either promotion").await?;
    let (_, record_key, record) = output.next().await?;
    ensure!(
        record_key == key && Some(record.clone()) == after.outputs[&key].first().cloned(),
        "the reader saw {record_key} {record:?} in place of the output of {key}"
    );

    let landed = fixture.holds.commit_provisional();
    landed.arm(1);
    ledger.release();
    timeout(GUARD, landed.entered())
        .await
        .map_err(|_| eyre!("the promotion of {LEDGER} never landed"))?;
    landed.release();
    ensure_state(fixture, &after, &after.state, "while the index gate holds").await?;
    ensure!(
        !promote.is_finished(),
        "the promote finished while the index gate holds"
    );

    index.release();
    let promoted = timeout(GUARD, promote)
        .await
        .map_err(|_| eyre!("the promote never finished"))??;
    ensure!(promoted.is_some(), "the promote did not finish");
    ensure_state(fixture, &after, &after.state, "after both promotions").await
}

/// Checks that the committed value of each field of `all` is the value in
/// `expected`. A field absent from `expected` is not committed.
async fn ensure_state<S, R>(
    fixture: &Fixture<S, R>,
    all: &Outcome,
    expected: &BTreeMap<Field, Option<serde_json::Value>>,
    moment: &str,
) -> Result<()>
where
    S: CellStore,
    R: CommittedCellSource<Values>,
{
    let committed = fixture.committed(all.state.keys()).await?;
    let expected: BTreeMap<_, _> = all
        .state
        .keys()
        .map(|field| (field.clone(), expected.get(field).cloned().flatten()))
        .collect();
    ensure!(
        committed == expected,
        "{moment}, the committed state is {committed:?} and not {expected:?}"
    );
    Ok(())
}
