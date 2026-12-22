//! A partition restart with a durable decision.
//!
//! The first owner runs one real handler call, which changes two collections
//! and sends one record. It saves the decision of its batch, and then
//! crashes at one point of the publish. The next owner keeps the durable
//! memory stores and the broker, and recovers the batch before any dispatch.
//! A recovery that resends can crash too, on either side of the update that
//! saves the new offsets. The owner after it then recovers again.
//!
//! Each owner has another source system and another partitioner. So a
//! resend that builds its record again from the current owner sends other
//! bytes or uses another partition, and the test sees it.
//!
//! After the last recovery, the result equals one uninterrupted run: the
//! committed state of the call, exactly one visible copy of the original
//! record, the dedup id of the event, an idle row, and one handler call.
//! Across all recoveries, each cell that the stage left provisional is read
//! once, and each collection that the first owner did not promote gets one
//! promotion.

mod owner;
mod retired;
mod revoke;
mod selection;
mod stop;
mod upgrade;

use super::broker::Broker;
use super::dispatch::{Dispatch, EVENT, Setup};
use super::fixture::{GUARD, INDEX, LEDGER};
use super::handler::Keys;
use super::oracle::{Call, Op, expect};
use crate::decision::limits::{Budget, Limits, TRANSACTION};
use crate::decision::store::{DecisionStore, DecisionWriter, Pending};
use crate::decision::{Decision, SegmentKey};
use crate::producer::transaction::Outgoing;
use crate::state::store::CELL_BATCH;
use crate::test_util::TEST_RUNTIME;
use crate::tracing::init_test_logging;
use color_eyre::eyre::{Result, bail, ensure, eyre};
use owner::{Gated, Mode, recover, triggers};
use serde_json::json;
use std::future::pending;
use std::sync::atomic::Ordering;
use tokio::time::timeout;

/// The records of the large call: the release requirement for one call.
const LARGE: usize = 10_000;

/// The dedup version of every owner.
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

/// The handler call of the first owner.
#[derive(Clone, Copy, Debug)]
enum Load {
    /// One record, under the default limits.
    One,
    /// This many records, each with its own key, under a call limit of
    /// exactly that many records. The call also sets more index entries
    /// than one read batch holds.
    Large(usize),
    /// The most records that the default limits allow, each with its own
    /// key. The capacity of each later client equals the bytes of the batch.
    Exact,
}

/// Where a recovery that resends crashes.
#[derive(Clone, Copy, Debug)]
enum Interrupt {
    /// After the resend, while the update of the offsets waits.
    BeforeUpdate,
    /// After the update of the offsets, while the commit waits.
    AfterUpdate,
    /// Before the resend, while each check of a destination fails.
    Check,
}

/// A crash after the decision, at each point of the publish, leaves a batch
/// that the next owner finishes before any dispatch. A transaction that a
/// crash left open gives an unresolved proof, and the row keeps its decision
/// until Kafka aborts the transaction.
///
/// A recovery that crashes before the update of the offsets leaves the
/// original offsets, and one that crashes after it leaves the new offsets.
/// Either way the row keeps the batch and its deadline, and the next owner
/// sends the records once more and commits them once. A recovery whose
/// destination check fails begins no transaction and keeps the row.
#[test]
fn a_restart_finishes_a_decided_batch() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        let open = [Crash::Decided, Crash::OnePromoted, Crash::Promoted];
        let interrupts = [
            None,
            Some(Interrupt::BeforeUpdate),
            Some(Interrupt::AfterUpdate),
            Some(Interrupt::Check),
        ];
        let cases = (open.into_iter())
            .flat_map(|crash| interrupts.map(move |interrupt| (crash, interrupt)))
            .chain([(Crash::Committed, None)]);
        for (crash, interrupt) in cases {
            restart(crash, interrupt, Load::One)
                .await
                .map_err(|error| eyre!("crash {crash:?}, interrupt {interrupt:?}: {error:#}"))?;
        }
        Ok(())
    })
}

/// A call of 10,000 records, each with its own key, decides one batch. It
/// sets more index entries than one read batch holds. The first owner
/// crashes before any promotion. An owner with the default limits then stops
/// and changes nothing, and the next owner crashes after it saved the new
/// offsets. The last owner sends the whole batch again in one transaction,
/// and a reader sees each original record once.
#[test]
fn a_restart_resends_a_large_batch_whole() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(restart(
        Crash::Decided,
        Some(Interrupt::AfterUpdate),
        Load::Large(LARGE),
    ))
}

/// A batch of the most records that the default limits allow aborts. Each
/// later client has a capacity of exactly the records and bytes of the
/// batch, so its resend fills the capacity. Recovery sends the batch again
/// whole, and a reader sees each original record once.
#[test]
fn a_restart_resends_a_batch_that_fills_the_capacity() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(restart(
        Crash::Decided,
        Some(Interrupt::AfterUpdate),
        Load::Exact,
    ))
}

impl Load {
    /// Sets the records, keys and limits of the first call.
    fn apply(self, setup: &mut Setup) -> Result<()> {
        match self {
            Self::One => {}
            Self::Large(sends) => {
                setup.sends = sends;
                let entries = (0..=CELL_BATCH.get())
                    .map(|entry| Op::Index(format!("wide-{entry}"), json!(entry)));
                setup.ops.extend(entries);
                setup.limits = Limits::new(Budget {
                    records: sends.max(TRANSACTION.records),
                    bytes: TRANSACTION.bytes,
                })?;
            }
            Self::Exact => setup.sends = TRANSACTION.records,
        }
        if setup.sends > 1 {
            setup.keys = Keys::Index;
        }
        Ok(())
    }
}

/// Checks that a reader sees each of the `sends` original records once, in
/// the order that the first owner sent them before any resend.
fn visible_once(broker: &Broker, sends: usize) -> Result<()> {
    let sent = broker.sent();
    let Some(originals) = sent.get(..sends) else {
        bail!("the first owner sent {} records, not {sends}", sent.len());
    };
    let committed = broker.committed();
    if committed != originals {
        let first = committed
            .iter()
            .zip(originals)
            .position(|(seen, sent)| seen != sent);
        bail!(
            "a reader sees {} records, not the {sends} original records; the first difference is \
             at {first:?}: {:?}",
            committed.len(),
            first.and_then(|index| committed.get(index)),
        );
    }
    Ok(())
}

/// Runs the first owner until `crash`, with the call of `load`. With
/// `interrupt`, the next owner crashes in its recovery there. The last
/// owner then recovers the batch.
async fn restart(crash: Crash, interrupt: Option<Interrupt>, load: Load) -> Result<()> {
    let name = format!("tx_restart_{crash:?}_{interrupt:?}_{load:?}").to_lowercase();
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
    let mut setup = Setup {
        gated,
        ..Setup::new(&name, broker.clone())
    };
    load.apply(&mut setup)?;
    let sends = setup.sends;
    let limits = setup.limits;
    let call = setup.call();
    let mut dispatch = Dispatch::start(setup).await?;
    stop_at(&dispatch, crash).await?;

    // The crash: the producers of the first owner die, and its task stops.
    let mut owner = broker.restarted();
    dispatch.handle.abort();
    drop((&mut dispatch.handle).await);
    drop(commits);

    // The provisional cells of each collection that recovery must promote.
    let open = [
        dispatch.fixture.provisional(&call.key, LEDGER).await?,
        dispatch.fixture.provisional(&call.key, INDEX).await?,
    ];

    let mut store = Gated::over(dispatch.decisions.clone(), limits);
    if let Load::Exact = load {
        let sent = broker.sent();
        let batch = sent.get(..sends).unwrap_or_default();
        let bytes = batch.iter().map(|raw| raw.size("")).sum();
        store.capacity = Budget {
            records: sends,
            bytes,
        };
    }
    if let Load::Large(_) = load {
        incompatible(&dispatch, &owner, &store, &name).await?;
    }
    if let Some(interrupt) = interrupt {
        owner = interrupted(&dispatch, &owner, &store, &name, interrupt).await?;
    }

    let before = store.writes.load(Ordering::SeqCst);
    let never = pending::<Result<()>>();
    if recover(
        &dispatch,
        &owner,
        &store,
        &format!("{name}_2"),
        VERSION,
        never,
    )
    .await?
    .is_some()
    {
        bail!("the last recovery stopped");
    }
    visible_once(&broker, sends)?;
    let writes = store.writes.load(Ordering::SeqCst) - before;
    let expected = if matches!(crash, Crash::Committed) {
        1
    } else {
        2
    };
    ensure!(
        writes == expected,
        "the last recovery wrote the row {writes} times, not {expected}"
    );

    settled(&dispatch, &call, &store).await?;
    let replays = owner.replays();
    ensure!(
        replays == 0,
        "a finished recovery holds {replays} proof permits"
    );

    let cells: usize = open.iter().sum();
    let promotes = open.iter().filter(|&&cells| cells > 0).count();
    let (read, wrote) = dispatch.fixture.restart_cost();
    ensure!(
        (read, wrote) == (cells, promotes),
        "the recoveries read {read} staged cells and wrote {wrote} times, not {cells} cells and \
         {promotes} promotions"
    );
    Ok(())
}

/// Checks that the row of `store` and the keyed state of `dispatch` equal one
/// uninterrupted run of `call`: the committed state of the call, the dedup id
/// of the event, an idle row, and one handler call.
async fn settled(dispatch: &Dispatch, call: &Call, store: &Gated) -> Result<()> {
    let state = expect([call]);
    let committed = dispatch.fixture.committed(state.keys()).await?;
    ensure!(
        committed == state,
        "the committed state is {committed:?}, not {state:?}"
    );
    ensure!(
        dispatch.fixture.recorded(EVENT).await?,
        "the event has no dedup record"
    );
    let row = DecisionWriter::open(store.inner.clone(), dispatch.segment, store.limits);
    let (_, pending) = row.await?;
    ensure!(pending == Pending::Idle, "the batch did not retire");
    let calls = *dispatch.calls.borrow();
    ensure!(calls == 1, "the handler ran {calls} times");
    Ok(())
}

/// Recovers the batch of `dispatch` as `owner`, and crashes the recovery at
/// `interrupt`. Checks the row that the crash leaves, and returns the next
/// owner.
async fn interrupted(
    dispatch: &Dispatch,
    owner: &Broker,
    store: &Gated,
    name: &str,
    interrupt: Interrupt,
) -> Result<Broker> {
    let saved = decided(store, dispatch.segment).await?;
    let begins = owner.begins();
    let mut checks = owner.checker().checks();
    let first = *checks.borrow();
    owner.checker().fail(matches!(interrupt, Interrupt::Check));
    let stop = async {
        let held = match interrupt {
            Interrupt::BeforeUpdate => {
                let held = store.hold.clone().write_owned().await;
                store.writing.notified().await;
                Some(held)
            }
            Interrupt::AfterUpdate => {
                let held = owner.hold_commits().await;
                owner.committing().await;
                Some(held)
            }
            Interrupt::Check => {
                // A second check shows that recovery retries the first.
                checks.wait_for(|checks| *checks >= first + 2).await?;
                let began = owner.begins() - begins;
                ensure!(began == 0, "a failed check began {began} transactions");
                None
            }
        };
        // The resend still holds the proof permit of its replay.
        let replays = owner.replays();
        ensure!(
            replays == 1,
            "the resend holds {replays} proof permits, not 1"
        );
        Ok::<_, color_eyre::Report>(held)
    };
    let crashed = recover(dispatch, owner, store, &format!("{name}_1"), VERSION, stop).await?;
    let Some((held, client)) = crashed else {
        bail!("the recovery finished before the crash");
    };
    // The producers of the interrupted owner die before its waits end.
    let next = owner.restarted();
    owner.checker().fail(false);
    drop(held);
    // A cancelled recovery keeps no capacity of its client.
    let idle = timeout(GUARD, client.idle()).await;
    ensure!(
        idle.is_ok_and(|idle| idle),
        "the cancelled recovery kept the capacity of the client"
    );
    let row = decided(store, dispatch.segment).await?;
    ensure!(
        (row.batch(), row.deadline()) == (saved.batch(), saved.deadline()),
        "the row after the interrupted recovery has another batch or deadline"
    );
    let moved = row.runs() != saved.runs();
    ensure!(
        moved == matches!(interrupt, Interrupt::AfterUpdate),
        "the interrupted recovery {} the offsets",
        if moved { "saved" } else { "did not save" }
    );
    Ok(next)
}

/// The decision in the row of `segment`.
async fn decided(store: &Gated, segment: SegmentKey) -> Result<Decision> {
    match DecisionWriter::open(store.inner.clone(), segment, store.limits).await? {
        (_, Pending::Decided(decision)) => Ok(*decision),
        (_, Pending::Idle) => bail!("the row lost its decision before recovery finished"),
    }
}

/// Recovers the batch of `dispatch` with the default limits, below the call
/// limit of the batch. The recovery must stop before any change, and name
/// the limit to raise.
async fn incompatible(
    dispatch: &Dispatch,
    owner: &Broker,
    store: &Gated,
    name: &str,
) -> Result<()> {
    let small = Gated::over(store.inner.clone(), Limits::DEFAULT);
    let segment = dispatch.segment;
    let before = small.inner.read(segment).await?;
    let begins = owner.begins();
    let never = pending::<Result<()>>();
    let case = format!("{name}_small");
    let Err(error) = recover(dispatch, owner, &small, &case, VERSION, never).await else {
        bail!("an owner below the call limit of the batch did not stop");
    };
    ensure!(
        format!("{error:#}").contains("Raise max_transactional_sends_per_call"),
        "an owner below the call limit of the batch stopped with {error:#}"
    );
    let writes = small.writes.load(Ordering::SeqCst);
    ensure!(
        writes == 0,
        "an owner below the call limit wrote {writes} times"
    );
    ensure!(
        small.inner.read(segment).await? == before,
        "an owner below the call limit changed the row"
    );
    let began = owner.begins() - begins;
    ensure!(
        began == 0,
        "an owner below the call limit began {began} transactions"
    );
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
