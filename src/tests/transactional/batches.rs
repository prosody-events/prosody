//! The ready runs of several keys of one partition share one batch: one
//! Kafka transaction and one decision. A batch that fails before its
//! decision releases its other members, and they publish in a later batch
//! with no second handler call. A member that gives up its decision stops
//! the partition. A member that holds its promotion holds the Kafka commit
//! of the batch. A batch whose Kafka commit fails keeps its decision, and the
//! next batch makes none.
//!
//! Each test holds the first lease or the first commit of the partition, so
//! the later members join while it waits.

use super::broker::{Broker, Seen};
use super::dispatch::{Dispatch, EVENT, KEY, Setup, TAG, TOPIC};
use super::fixture::{GUARD, LEDGER};
use super::handler::Keys;
use super::oracle::{Call, Op, expect};
use crate::Key;
use crate::decision::limits::TRANSACTION;
use crate::decision::store::Pending;
use crate::error::ErrorCategory;
use crate::producer::transaction::Ownership;
use crate::test_util::TEST_RUNTIME;
use crate::tracing::init_test_logging;
use color_eyre::eyre::{Result, bail, ensure, eyre};
use serde_json::json;
use std::fmt::{self, Display, Formatter};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::timeout;

/// The records of each call of the counting trace. Two such calls exceed
/// the record target of one transaction.
const HALF: usize = TRANSACTION.records / 2 + 1;

/// The batches of the counting trace.
const BATCHES: usize = 3;

/// The dispatch of each member after the first, with the count of its
/// handler calls.
type Members = Vec<(JoinHandle<()>, watch::Receiver<usize>)>;

/// How member A of the held promotion test ends.
#[derive(Clone, Copy)]
enum Ending {
    /// A leaves its batch while the gate holds its promotion.
    Leave,
    /// The gate releases A, and A promotes.
    Release,
}

impl Display for Ending {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Leave => "leave",
            Self::Release => "release",
        })
    }
}

/// The calls of several keys, ready while the first lease waits, share one
/// batch. The batch begins one transaction, writes one decision with one run
/// for each key, and commits once. Then the row clears.
///
/// While the Kafka commit waits, no member settles, and no source commits.
/// A clean stage records its dedup id only after the Kafka commit.
#[test]
fn ready_keys_share_one_batch() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        for (members, clean) in [(2, false), (5, true)] {
            one_batch(members, clean)
                .await
                .map_err(|error| eyre!("{members} members, clean {clean}: {error:#}"))?;
        }
        Ok(())
    })
}

/// Calls that cannot share a batch take one batch each. B batches begin B
/// transactions and write B decisions. Each batch leaves its decision for
/// the next one to replace, so the row clears once, after the last batch.
/// Admission queues each call for the next batch, and the call reserves its
/// capacity once.
#[test]
fn consecutive_batches_clear_the_row_once() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        let broker = Broker::default();
        let begins = broker.hold_begins().await;
        let mut setup = Setup::new("tx_batches_consecutive", broker.clone());
        setup.sends = HALF;
        setup.keys = Keys::Index;
        let calls = calls(&setup, BATCHES);
        let mut dispatch = Dispatch::start(setup).await?;
        let others = join(&dispatch, BATCHES, None).await?;
        drop(begins);

        let handled = finish(&mut dispatch, others).await?;
        ensure!(handled == [1; BATCHES], "the handler calls are {handled:?}");
        let reserved = dispatch.coordinator.inner().transactions().reservations();
        ensure!(
            broker.begins() == BATCHES && broker.commits() == BATCHES && reserved == BATCHES,
            "{BATCHES} batches made {} transactions, {} commits and {reserved} reservations",
            broker.begins(),
            broker.commits()
        );
        // The setup writes the idle row. Each batch decides, and the last
        // one clears.
        let writes = BATCHES + 2;
        ensure!(
            dispatch.decisions.writes() == writes,
            "{BATCHES} batches made {} row writes, not {writes}",
            dispatch.decisions.writes()
        );
        published(&dispatch, &calls, HALF, Keys::Index).await
    })
}

/// A member whose attempt fails after its records arrived aborts the
/// transaction of its batch. The other member joins a later batch with the
/// same records, and publishes once with no second handler call. The failed
/// member runs again and publishes.
#[test]
fn a_failed_member_releases_the_others() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        let broker = Broker::default();
        let begins = broker.hold_begins().await;
        let setup = Setup::new("tx_batches_failed", broker.clone());
        let calls = calls(&setup, 2);
        let mut dispatch = Dispatch::start(setup).await?;
        let others = join(&dispatch, 2, Some(1)).await?;
        drop(begins);

        let handled = finish(&mut dispatch, others).await?;
        ensure!(handled == [1, 2], "the handler calls are {handled:?}");
        ensure!(
            broker.aborts() == 1 && broker.commits() + 1 == broker.begins(),
            "{} transactions made {} commits and {} aborts",
            broker.begins(),
            broker.commits(),
            broker.aborts()
        );
        published(&dispatch, &calls, 1, Keys::State).await
    })
}

/// A member that gives up its decision stops the partition. Member 1 fails
/// after its records arrived, so member 0 joins a later batch. The client
/// loses the partition before that batch begins, so member 0 gives up with
/// one handler call and leaves its source uncommitted.
#[test]
fn a_member_that_gives_up_its_decision_stops_the_partition() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        let broker = Broker::default();
        let begins = broker.hold_begins().await;
        let aborts = broker.hold_aborts().await;
        let mut dispatch =
            Dispatch::start(Setup::new("tx_batches_gives_up", broker.clone())).await?;
        let others = join(&dispatch, 2, Some(1)).await?;
        let aborting = broker.aborting();
        drop(begins);
        timeout(GUARD, aborting)
            .await
            .map_err(|_| eyre!("the first batch never aborted"))?;

        // Member 0 read the send, so the abort releases it at its decide.
        dispatch.prepared(2).await?;
        let begins = broker.hold_begins().await;
        drop(aborts);
        dispatch.placed(3).await?;
        dispatch.owner.relinquish();
        drop(begins);

        let handled = finish(&mut dispatch, others).await?;
        ensure!(
            handled.first() == Some(&1),
            "the handler calls are {handled:?}"
        );
        ensure!(
            dispatch.tracker.watermark().is_none(),
            "the source of member 0 committed"
        );
        ensure!(
            !dispatch.owner.owned(),
            "the assignment is still owned after member 0 gave up"
        );
        Ok(())
    })
}

/// A failed commit leaves only A's decision for recovery. B aborts any
/// records it sent. Neither event settles.
#[test]
fn a_failed_commit_keeps_its_decision_over_the_next_batch() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        let broker = Broker::default();
        let mut setup = Setup::new("tx_batches_failed_commit", broker.clone());
        setup.gated = &[LEDGER];
        let later_call = Call {
            key: key(1),
            ..setup.call()
        };
        let mut dispatch = Dispatch::start(setup).await?;
        let gate = dispatch.gate(LEDGER)?;
        timeout(GUARD, gate.entered())
            .await
            .map_err(|_| eyre!("batch A never reached its promotion"))?;
        let (later, _) = dispatch.other(&key(1), event(1)?, None).await?;
        dispatch.placed(2).await?;
        broker.fail_commits(true);
        gate.release();

        dispatch.abandoned().await?;
        timeout(GUARD, later)
            .await
            .map_err(|_| eyre!("the member of batch B never finished"))??;
        let Pending::Decided(decision) = dispatch.pending().await? else {
            bail!("the row lost the decision of A");
        };
        let keys: Vec<_> = decision.runs().iter().map(|run| &*run.key).collect();
        ensure!(keys == [KEY], "unexpected decision keys {keys:?}");
        ensure!(
            !dispatch.fixture.recorded(event(1)?).await?,
            "the event of batch B recorded its dedup id"
        );
        // Revocation can close the producer before checkout returns a lease.
        ensure!(timeout(GUARD, dispatch.coordinator.inner().transactions().idle()).await?);
        let commits = broker.commits();
        ensure!(commits == 1, "expected one commit request, got {commits}");
        ensure!(broker.only_pending(KEY), "only A may have an open record");
        let state = expect([&later_call]);
        let committed = dispatch.fixture.committed(state.keys()).await?;
        ensure!(
            committed.values().all(Option::is_none),
            "batch B changed the committed state to {committed:?}"
        );
        Ok(())
    })
}

/// A member that holds its promotion holds the Kafka commit of its batch.
/// The gate holds the ledger of member A. Member B of another key changes
/// only its index, and promotes while A waits. Until A promoted, no record
/// is visible, no source commits, and no member settles. If A then leaves,
/// the batch requests no commit. If A promotes, both members publish in the
/// one transaction.
#[test]
fn a_held_promotion_holds_the_commit_of_its_batch() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        for ending in [Ending::Leave, Ending::Release] {
            held(ending)
                .await
                .map_err(|error| eyre!("member A ends with a {ending}: {error:#}"))?;
        }
        Ok(())
    })
}

/// Runs `members` calls in one batch, each with a promoted stage or, when
/// `clean`, with a clean stage.
async fn one_batch(members: usize, clean: bool) -> Result<()> {
    let name = format!("tx_batches_one_{members}_{clean}");
    let broker = Broker::default();
    let begins = broker.hold_begins().await;
    let commits = broker.hold_commits().await;
    let mut setup = Setup::new(&name, broker.clone());
    if clean {
        setup.ops = Vec::new();
    }
    let calls = calls(&setup, members);
    let mut dispatch = Dispatch::start(setup).await?;
    let others = join(&dispatch, members, None).await?;
    drop(begins);
    timeout(GUARD, broker.committing())
        .await
        .map_err(|_| eyre!("the batch never committed"))?;

    let Pending::Decided(decision) = dispatch.pending().await? else {
        bail!("no decision is saved while the commit waits");
    };
    let outputs: Vec<usize> = (decision.runs().iter())
        .map(|run| run.outputs.len())
        .collect();
    ensure!(
        outputs == vec![1; members],
        "the decision has outputs {outputs:?}"
    );
    let settled =
        dispatch.handle.is_finished() || others.iter().any(|(handle, _)| handle.is_finished());
    ensure!(!settled, "a member settled before the Kafka commit");
    ensure!(
        dispatch.tracker.watermark().is_none(),
        "a source committed before the Kafka commit"
    );
    if clean {
        for index in 0..members {
            ensure!(
                !dispatch.fixture.recorded(event(index)?).await?,
                "member {index} recorded its dedup id before the Kafka commit"
            );
        }
    }
    drop(commits);

    let handled = finish(&mut dispatch, others).await?;
    ensure!(
        handled == vec![1; members],
        "the handler calls are {handled:?}"
    );
    ensure!(
        broker.begins() == 1 && broker.commits() == 1 && dispatch.decisions.writes() == 3,
        "{} transactions, {} commits and {} row writes",
        broker.begins(),
        broker.commits(),
        dispatch.decisions.writes()
    );
    published(&dispatch, &calls, 1, Keys::State).await
}

/// Holds the promotion of member A while member B promotes, then ends A
/// with `ending`.
async fn held(ending: Ending) -> Result<()> {
    let name = format!("tx_batches_held_{ending}");
    let broker = Broker::default();
    let begins = broker.hold_begins().await;
    let mut setup = Setup::new(&name, broker.clone());
    setup.ops = vec![Op::Ledger(json!(1_i32))];
    setup.gated = &[LEDGER];
    let held = setup.call();
    let other = Call {
        key: key(1),
        ops: vec![Op::Index("event".to_owned(), json!(1_i32))],
    };
    let mut dispatch = Dispatch::start(setup).await?;
    // The hold parks the promotion of member B after it landed, and before
    // B reports it.
    let landed = dispatch.fixture.holds.clone();
    landed.commit_provisional().arm(1);
    dispatch.placed(1).await?;
    let ops = other.ops.clone().into();
    let (member, called) = dispatch.member(&other.key, ops, event(1)?, None).await?;
    dispatch.placed(2).await?;
    drop(begins);

    let gate = dispatch.gate(LEDGER)?;
    timeout(GUARD, gate.entered())
        .await
        .map_err(|_| eyre!("member A never reached its promotion"))?;
    timeout(GUARD, landed.commit_provisional().entered())
        .await
        .map_err(|_| eyre!("member B never promoted"))?;
    let promoted = expect([&other]);
    let committed = dispatch.fixture.committed(promoted.keys()).await?;
    ensure!(
        committed == promoted,
        "member B has the state {committed:?} while A holds its promotion"
    );
    let settled = dispatch.handle.is_finished() || member.is_finished();
    ensure!(
        !settled
            && broker.commits() == 0
            && broker.visible().is_empty()
            && dispatch.tracker.watermark().is_none(),
        "the batch published while member A held its promotion"
    );
    landed.commit_provisional().release();
    timeout(GUARD, dispatch.seen.committing())
        .await
        .map_err(|_| eyre!("member B never requested the commit of its batch"))?;

    match ending {
        // A never reports its promotion. Member B ends only after its batch
        // stopped or committed, so a commit request for B alone shows here.
        Ending::Leave => {
            dispatch.handle.abort();
            ensure!(
                (&mut dispatch.handle)
                    .await
                    .is_err_and(|error| error.is_cancelled()),
                "member A finished while the gate held its promotion"
            );
            timeout(GUARD, member)
                .await
                .map_err(|_| eyre!("member B never finished after member A left"))??;
            ensure!(
                broker.commits() == 0,
                "the batch requested its Kafka commit before member A reported its promotion"
            );
            Ok(())
        }
        Ending::Release => {
            gate.release();
            let handled = finish(&mut dispatch, vec![(member, called)]).await?;
            ensure!(handled == [1, 1], "the handler calls are {handled:?}");
            published(&dispatch, &[held, other], 1, Keys::State).await
        }
    }
}

/// The key of member `index`. Member 0 is the call of the dispatch.
fn key(index: usize) -> String {
    if index == 0 {
        KEY.to_owned()
    } else {
        format!("{KEY}-{index}")
    }
}

/// The event of member `index`.
fn event(index: usize) -> Result<u128> {
    Ok(EVENT + u128::try_from(index)?)
}

/// The call of `setup` for the key of each of `members` members.
fn calls(setup: &Setup, members: usize) -> Vec<Call> {
    (0..members)
        .map(|index| Call {
            key: key(index),
            ops: setup.ops.clone(),
        })
        .collect()
}

/// Dispatches members 1 to `members - 1`, each after the one before it
/// joined a batch. The first attempt of member `failing` fails.
async fn join(dispatch: &Dispatch, members: usize, failing: Option<usize>) -> Result<Members> {
    let mut others = Vec::with_capacity(members);
    dispatch.placed(1).await?;
    for index in 1..members {
        let failure = (failing == Some(index)).then_some(ErrorCategory::Transient);
        others.push(dispatch.other(&key(index), event(index)?, failure).await?);
        dispatch.placed(index + 1).await?;
    }
    Ok(others)
}

/// Waits for every member, and returns the handler calls of each member in
/// member order.
async fn finish(dispatch: &mut Dispatch, others: Members) -> Result<Vec<usize>> {
    dispatch.finished().await?;
    let mut calls = vec![*dispatch.calls.borrow()];
    for (handle, called) in others {
        timeout(GUARD, handle)
            .await
            .map_err(|_| eyre!("a member never finished"))??;
        calls.push(*called.borrow());
    }
    Ok(calls)
}

/// Checks that each call published once: a reader sees each of the `sends`
/// records of every call once, the state of every call is committed, each
/// event recorded, and the row is idle.
async fn published(dispatch: &Dispatch, calls: &[Call], sends: usize, keys: Keys) -> Result<()> {
    let mut expected: Vec<Seen> = (calls.iter())
        .flat_map(|call| {
            (0..sends).map(move |index| {
                let key = match keys {
                    Keys::State => call.key.clone(),
                    Keys::Index => index.to_string(),
                };
                let payload: Box<[u8]> = Box::from([TAG].as_slice());
                (TOPIC.into(), Key::from(key), Some(payload))
            })
        })
        .collect();
    expected.sort_by(|left, right| left.1.cmp(&right.1));
    let mut visible = dispatch.broker.visible();
    visible.sort_by(|left, right| left.1.cmp(&right.1));
    ensure!(
        visible == expected,
        "a reader sees {} records, not one copy of each of the {} records",
        visible.len(),
        expected.len()
    );

    let state = expect(calls);
    let committed = dispatch.fixture.committed(state.keys()).await?;
    ensure!(
        committed == state,
        "the committed state is {committed:?}, not {state:?}"
    );
    for index in 0..calls.len() {
        ensure!(
            dispatch.fixture.recorded(event(index)?).await?,
            "member {index} has no dedup record"
        );
    }
    ensure!(
        dispatch.pending().await? == Pending::Idle,
        "the last batch did not clear the row"
    );
    Ok(())
}
