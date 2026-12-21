//! The held sends of a real handler stay hidden until every promotion of their
//! stage finishes. A call with no send does no transactional work.
//!
//! [`Dispatch`] runs one handler call through retry, the leaf handler and the
//! settle boundary over the transactional coordinator.

use super::broker::{Broker, Seen};
use super::dispatch::{Dispatch, KEY, Setup, TOPIC, WINDOW, sent};
use super::fixture::{GUARD, INDEX, LEDGER};
use super::handler::Input;
use super::oracle::{Call, Op, State, expect};
use crate::decision::store::Pending;
use crate::test_util::TEST_RUNTIME;
use crate::timers::duration::CompactDuration;
use crate::tracing::init_test_logging;
use color_eyre::eyre::{OptionExt, Result, bail, ensure, eyre};
use serde_json::json;
use std::time::Duration;
use tokio::time::timeout;

/// The delivery delay of the broker. It is longer than the one-second
/// resolution of the deadline, so a clock read after the delivery gives a
/// later deadline.
const DELAY: Duration = Duration::from_secs(2);

/// Which collection promotes last, and the change of the index.
#[derive(Clone, Copy, Debug)]
enum Last {
    /// The ledger promotes last.
    Ledger,
    /// The index promotes last, with a new entry.
    Index,
    /// The index promotes last, and a section clear is its only change.
    Clear,
}

/// A real handler call publishes its record only after both promotions of
/// its stage. Each collection promotes last in turn. While a gate holds, the
/// broker has no commit request and no visible record, and the source stays
/// uncommitted. The broker counts a commit request before the last release
/// as early. After the release, the broker shows exactly the one record.
///
/// The broker delivers each record late. The saved recovery deadline still
/// counts from before the first enqueue.
#[test]
fn each_collection_promotes_last_in_turn() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        for last in [Last::Ledger, Last::Index, Last::Clear] {
            gated(last).await?;
        }
        Ok(())
    })
}

/// A call with no `ReadCommitted` change publishes its record after a clean
/// stage.
#[test]
fn a_clean_stage_publishes_its_record() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        let mut setup = Setup::new("tx_publish_clean", Broker::default());
        setup.ops = Vec::new();
        Dispatch::start(setup)
            .await?
            .published(&[sent()], &State::new())
            .await
    })
}

/// An excise record of a selected partition makes the same call as a
/// message. Its held record publishes once, after its stage promotes and
/// before the source commits.
///
/// Falsify: end an excise record without the settle boundary.
#[test]
fn an_excise_record_publishes_its_held_record() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        let mut setup = Setup::new("tx_publish_excise", Broker::default());
        setup.input = Input::Excise;
        let state = expect([&setup.call()]);
        Dispatch::start(setup)
            .await?
            .published(&[sent()], &state)
            .await
    })
}

/// A call with no send makes no prepare, so it reserves no capacity, leases
/// no producer, begins no transaction and writes no decision. A tombstone
/// counts as one send.
#[test]
fn only_a_send_does_transactional_work() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        for tombstone in [false, true] {
            let name = format!("tx_publish_zero_{tombstone}");
            let broker = Broker::default();
            let mut setup = Setup::new(&name, broker.clone());
            setup.sends = 0;
            setup.tombstone = tombstone;
            let after = expect([&setup.call()]);
            let dispatch = Dispatch::start(setup).await?;
            let (seen, decisions) = (dispatch.seen.clone(), dispatch.decisions.clone());
            let coordinator = dispatch.coordinator.clone();
            let records: Vec<Seen> = tombstone
                .then(|| (TOPIC.into(), KEY.into(), None))
                .into_iter()
                .collect();
            dispatch.published(&records, &after).await?;

            let sends = usize::from(tombstone);
            // The setup writes the idle row. A batch decides and clears it.
            let writes = 1 + 2 * sends;
            let reserved = coordinator.inner().transactions().reservations();
            ensure!(
                seen.prepares() == sends && reserved == sends && broker.begins() == sends,
                "{sends} sends made {} prepares, {reserved} reservations and {} transactions",
                seen.prepares(),
                broker.begins()
            );
            ensure!(
                decisions.writes() == writes,
                "{sends} sends made {} row writes, not {writes}",
                decisions.writes()
            );
        }
        Ok(())
    })
}

/// Seeds the key, then publishes one event whose collection `last` promotes
/// last.
async fn gated(last: Last) -> Result<()> {
    let (first, held, change) = match last {
        Last::Ledger => (INDEX, LEDGER, Op::Index("event".to_owned(), json!(1_i32))),
        Last::Index => (LEDGER, INDEX, Op::Index("event".to_owned(), json!(1_i32))),
        Last::Clear => (LEDGER, INDEX, Op::ClearIndex),
    };
    let seed = Call {
        key: KEY.to_owned(),
        ops: vec![
            Op::Ledger(json!(0_i32)),
            Op::Index("seed".to_owned(), json!(0_i32)),
        ],
    };
    let name = format!("tx_publish_{last:?}");
    let broker = Broker::delayed(DELAY);
    broker.forbid_commits();
    let mut setup = Setup::new(&name, broker);
    setup.gated = &[LEDGER, INDEX];
    setup.seed = Some(seed.clone());
    setup.ops = vec![Op::Ledger(json!(1_i32)), change];
    let event = setup.call();
    let dispatch = Dispatch::start(setup).await?;

    let (first_gate, last_gate) = (dispatch.gate(first)?, dispatch.gate(held)?);
    for gate in [&first_gate, &last_gate] {
        timeout(GUARD, gate.entered())
            .await
            .map_err(|_| eyre!("a promotion never reached its gate"))?;
    }
    let seeded = expect([&seed]);
    let after = expect([&seed, &event]);
    let before: State = (after.keys())
        .map(|field| (field.clone(), seeded.get(field).cloned().flatten()))
        .collect();
    dispatch.hidden(&before, "while both gates hold").await?;
    deadline(&dispatch).await?;

    let landed = dispatch.fixture.holds.commit_provisional();
    landed.arm(1);
    first_gate.release();
    timeout(GUARD, landed.entered())
        .await
        .map_err(|_| eyre!("the promotion of {first} never landed"))?;
    landed.release();
    let holding = format!("while the gate of {held} holds");
    dispatch.hidden(&after, &holding).await?;

    dispatch.broker.allow_commits();
    last_gate.release();
    dispatch.published(&[sent()], &after).await
}

/// Checks the saved recovery deadline: it counts from at most the first
/// enqueue, not from the late delivery.
async fn deadline(dispatch: &Dispatch) -> Result<()> {
    let Pending::Decided(decision) = dispatch.pending().await? else {
        bail!("no decision is saved while the promotions wait");
    };
    let first = (dispatch.broker.first_enqueue()).ok_or_eyre("no record reached the broker")?;
    let latest = first.add_duration(CompactDuration::new(WINDOW))?;
    ensure!(
        decision.deadline() <= latest,
        "the deadline {} is later than {latest}: the clock read followed the enqueue",
        decision.deadline()
    );
    Ok(())
}
