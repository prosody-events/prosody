//! When the state changes of one stage become visible to a reader outside
//! the owner.
//!
//! One call updates two `ReadCommitted` collections, a ledger and an index.
//! A gate parks the promotion of each collection before it reaches the memory
//! store. The test releases one gate, waits for that promotion to land, and
//! then releases the other gate. It reads the committed state at each step.
//!
//! No change of the stage is visible before the first Committed row. Every
//! change of the stage is visible after it, while the other promotion still
//! waits. The Staged row of each collection lists every collection of the
//! stage, so the first Committed row certifies the Staged rows of the others.
//! The promote returns only after both promotions land.

use super::fixture::{Fixture, GUARD, INDEX, LEDGER};
use super::oracle::{Call, Op, State, expect};
use crate::error::RetryAlert;
use crate::state::StateName;
use crate::test_util::TEST_RUNTIME;
use crate::tracing::init_test_logging;
use color_eyre::eyre::{Result, ensure, eyre};
use serde_json::json;
use tokio::spawn;
use tokio::time::timeout;

/// The change of the index in the event.
#[derive(Clone, Copy, Debug)]
enum Shape {
    /// The index gets a new entry.
    Cells,
    /// The index gets only a section clear.
    Clear,
}

/// The first Committed row makes the whole stage visible. Each case runs
/// with each collection promoted first.
#[test]
fn the_first_committed_row_shows_the_whole_stage() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        let fixture = Fixture::new("tx_visibility")?;
        for shape in [Shape::Cells, Shape::Clear] {
            for first in [LEDGER, INDEX] {
                gated(&fixture, shape, first).await?;
            }
        }
        Ok(())
    })
}

/// Commits a seed call, then promotes one event for a key of its own. The
/// promotion of `first` lands first.
async fn gated(fixture: &Fixture, shape: Shape, first: &str) -> Result<()> {
    let key = format!("{shape:?}-{first}");
    let seed = Call {
        key: key.clone(),
        ops: vec![
            Op::Ledger(json!(0_i32)),
            Op::Index("seed".to_owned(), json!(0_i32)),
        ],
    };
    let change = match shape {
        Shape::Cells => Op::Index("event".to_owned(), json!(1_i32)),
        Shape::Clear => Op::ClearIndex,
    };
    let event = Call {
        key: key.clone(),
        ops: vec![Op::Ledger(json!(1_i32)), change],
    };
    let seeded = expect([&seed]);
    let after = expect([&seed, &event]);
    let before: State = after
        .keys()
        .map(|field| (field.clone(), seeded.get(field).cloned().flatten()))
        .collect();

    fixture.commit(&seed, 1).await?;
    let staged = fixture.stage(&event, 2, ()).await?;

    let second = if first == LEDGER { INDEX } else { LEDGER };
    let first_gate = fixture.holds.promotion(&StateName::try_new(first)?);
    let second_gate = fixture.holds.promotion(&StateName::try_new(second)?);
    first_gate.arm(1);
    second_gate.arm(1);
    let landed = fixture.holds.commit_provisional().landed();
    let holds = fixture.holds.clone();
    let promote = spawn(async move {
        let promoted = staged.promote(&RetryAlert::default(), || false).await;
        (promoted, holds.commit_provisional().landed() - landed)
    });
    for (name, gate) in [(first, &first_gate), (second, &second_gate)] {
        timeout(GUARD, gate.entered())
            .await
            .map_err(|_| eyre!("the promotion of {name} never reached its gate"))?;
    }
    ensure_state(fixture, &before, "before either promotion").await?;

    let first_landed = fixture.holds.commit_provisional();
    first_landed.arm(1);
    first_gate.release();
    timeout(GUARD, first_landed.entered())
        .await
        .map_err(|_| eyre!("the promotion of {first} never landed"))?;
    first_landed.release();
    let holding = format!("while the gate of {second} holds");
    ensure_state(fixture, &after, &holding).await?;

    second_gate.release();
    let (promoted, promotions) = timeout(GUARD, promote)
        .await
        .map_err(|_| eyre!("the promote never finished"))??;
    ensure!(promoted.is_some(), "the promote did not finish");
    ensure!(
        promotions == 2,
        "the promote returned after {promotions} promotions, not after both"
    );
    ensure_state(fixture, &after, "after both promotions").await
}

/// Checks that the committed state of the fields of `expected` is
/// `expected`.
async fn ensure_state(fixture: &Fixture, expected: &State, moment: &str) -> Result<()> {
    let committed = fixture.committed(expected.keys()).await?;
    ensure!(
        committed == *expected,
        "{moment}, the committed state is {committed:?} and not {expected:?}"
    );
    Ok(())
}
