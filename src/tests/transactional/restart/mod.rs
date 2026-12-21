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

mod selection;
mod stop;

use super::broker::{Broker, Owner};
use super::dispatch::{Dispatch, EVENT, Setup, TOPIC, WINDOW};
use super::fixture::{GUARD, INDEX, LEDGER};
use super::handler::Keys;
use super::oracle::expect;
use super::probes::{Decisions, Lost};
use crate::coordinator::Settings;
use crate::coordinator::Transactional;
use crate::decision::limits::{Budget, Limits, TRANSACTION};
use crate::decision::store::{DecisionStore, DecisionWriter, Pending};
use crate::decision::{Decision, Destination, SegmentKey, TopicId};
use crate::producer::transaction::{TransactionConfiguration, Transactions};
use crate::recovery::{Recovering, Sending};
use crate::state::manager::Recover;
use crate::test_util::TEST_RUNTIME;
use crate::timers::duration::CompactDuration;
use crate::timers::test_support::setup_timer_manager;
use crate::tracing::init_test_logging;
use bytes::Bytes;
use color_eyre::eyre::{Result, bail, ensure, eyre};
use futures::future::{Either, select};
use std::future::pending;
use std::num::NonZeroU16;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::{Notify, RwLock};
use tokio::time::timeout;
use uuid::Uuid;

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

/// The producer of a recovering client.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
    /// The client has no producer.
    NoProducer,
    /// The handlers of the partition send through the ordinary producer.
    Unselected,
    /// The handlers of the partition send transactionally.
    Selected,
}

/// Where a recovery that resends crashes.
#[derive(Clone, Copy, Debug)]
enum Interrupt {
    /// After the resend, while the update of the offsets waits.
    BeforeUpdate,
    /// After the update of the offsets, while the commit waits.
    AfterUpdate,
}

/// The decision store of a recovering owner. It counts the writes that
/// reach the store, and a test can hold each write.
#[derive(Clone)]
struct Gated {
    inner: Decisions,
    /// The limits of the client that owns the row.
    limits: Limits,
    /// The producer of the client that owns the row.
    mode: Mode,
    reads: Arc<AtomicUsize>,
    writes: Arc<AtomicUsize>,
    hold: Arc<RwLock<()>>,
    writing: Arc<Notify>,
}

impl Gated {
    /// A store over `inner`, for a selected client with `limits`.
    fn over(inner: Decisions, limits: Limits) -> Self {
        Self {
            inner,
            limits,
            mode: Mode::Selected,
            reads: Arc::default(),
            writes: Arc::default(),
            hold: Arc::default(),
            writing: Arc::default(),
        }
    }
}

impl DecisionStore for Gated {
    type Error = Lost;

    async fn read(&self, key: SegmentKey) -> Result<Option<Bytes>, Lost> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        self.inner.read(key).await
    }

    async fn write(&self, key: SegmentKey, pending: Bytes) -> Result<(), Lost> {
        self.writing.notify_one();
        let _held = self.hold.read().await;
        self.writes.fetch_add(1, Ordering::SeqCst);
        self.inner.write(key, pending).await
    }
}

/// A crash after the decision, at each point of the publish, leaves a batch
/// that the next owner finishes before any dispatch. A transaction that a
/// crash left open gives an unresolved proof, and the row keeps its decision
/// until Kafka aborts the transaction.
///
/// A recovery that crashes before the update of the offsets leaves the
/// original offsets, and one that crashes after it leaves the new offsets.
/// Either way the row keeps the batch and its deadline, and the next owner
/// sends the records once more and commits them once.
#[test]
fn a_restart_finishes_a_decided_batch() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        let open = [Crash::Decided, Crash::OnePromoted, Crash::Promoted];
        let interrupts = [
            None,
            Some(Interrupt::BeforeUpdate),
            Some(Interrupt::AfterUpdate),
        ];
        let cases = (open.into_iter())
            .flat_map(|crash| interrupts.map(move |interrupt| (crash, interrupt)))
            .chain([(Crash::Committed, None)]);
        for (crash, interrupt) in cases {
            restart(crash, interrupt, 1)
                .await
                .map_err(|error| eyre!("crash {crash:?}, interrupt {interrupt:?}: {error:#}"))?;
        }
        Ok(())
    })
}

/// A call of 10,000 records, each with its own key, decides one batch. The
/// first owner crashes before any promotion, and the next owner crashes
/// after it saved the new offsets. The last owner sends the whole batch
/// again in one transaction, and a reader sees each original record once.
#[test]
fn a_restart_resends_a_large_batch_whole() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(restart(Crash::Decided, Some(Interrupt::AfterUpdate), LARGE))
}

/// Runs the first owner until `crash`, with a call that sends `sends`
/// records. With `interrupt`, the next owner crashes in its recovery there.
/// The last owner then recovers the batch.
///
/// A call of more than one record gives each record its own key, under a
/// call limit of exactly `sends` records.
async fn restart(crash: Crash, interrupt: Option<Interrupt>, sends: usize) -> Result<()> {
    let name = format!("tx_restart_{crash:?}_{interrupt:?}_{sends}").to_lowercase();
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
    if sends > 1 {
        setup.sends = sends;
        setup.keys = Keys::Index;
        setup.limits = Limits::new(Budget {
            records: sends.max(TRANSACTION.records),
            bytes: TRANSACTION.bytes,
        })?;
    }
    let limits = setup.limits;
    let call = setup.call();
    let mut dispatch = Dispatch::start(setup).await?;
    stop_at(&dispatch, crash).await?;

    // The crash: the producers of the first owner die, and its task stops.
    let mut owner = broker.restarted();
    dispatch.handle.abort();
    drop((&mut dispatch.handle).await);
    drop(commits);

    let store = Gated::over(dispatch.decisions.clone(), limits);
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

    let state = expect([&call]);
    let committed = dispatch.fixture.committed(state.keys()).await?;
    ensure!(
        committed == state,
        "the committed state is {committed:?}, not {state:?}"
    );
    // The first owner sent the original records before any resend.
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
    ensure!(
        dispatch.fixture.recorded(EVENT).await?,
        "the event has no dedup record"
    );
    let (_, pending) = DecisionWriter::open(store.inner, dispatch.segment, limits).await?;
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
    let stop = async {
        let held = match interrupt {
            Interrupt::BeforeUpdate => {
                let held = store.hold.clone().write_owned().await;
                store.writing.notified().await;
                held
            }
            Interrupt::AfterUpdate => {
                let held = owner.hold_commits().await;
                owner.committing().await;
                held
            }
        };
        Ok::<_, color_eyre::Report>(held)
    };
    let crashed = recover(dispatch, owner, store, &format!("{name}_1"), VERSION, stop).await?;
    let Some(held) = crashed else {
        bail!("the recovery finished before the crash");
    };
    // The producers of the interrupted owner die before its waits end.
    let next = owner.restarted();
    drop(held);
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

/// Recovers the batch of `dispatch` as the owner that sees `broker`, with
/// the cache of its cell store in the fjall keyspace `name`. When the open
/// transaction gives an unresolved proof, the test checks that the row keeps
/// its decision and then lets Kafka abort the transaction.
///
/// The owner derives dedup ids with `version`, and has the producer of the
/// mode of `store`. When `stop` completes first, the recovery stops as at a
/// crash, and the function returns what `stop` returned. Otherwise the
/// recovery must succeed, and the function returns `None`.
///
/// After a success, the function calls the hook once more, as before the
/// next dispatch. That call must read no row, write no row and begin no
/// transaction. Only a selected client then sends transactionally.
async fn recover<H>(
    dispatch: &Dispatch,
    broker: &Broker,
    store: &Gated,
    name: &str,
    version: &str,
    stop: impl Future<Output = Result<H>>,
) -> Result<Option<H>> {
    let restarted = dispatch.fixture.restarted(name)?;
    let (_timers, timers, _shutdown) = setup_timer_manager().await?;
    let limits = store.limits;
    let config = TransactionConfiguration {
        max_concurrent_transactions: NonZeroU16::MIN,
        timeout: Duration::from_secs(10),
        capacity: limits.queue(),
    };
    let settings = Settings {
        destinations: Arc::from([Destination {
            name: TOPIC.into(),
            id: TopicId::from(Uuid::new_v4()),
        }]),
        version: Arc::from(version),
        window: CompactDuration::new(WINDOW),
        limits,
    };
    let transactions = Arc::new(Transactions::new(broker.clone(), config)?);
    let sending = match store.mode {
        Mode::NoProducer => Sending::NoProducer,
        Mode::Unselected => Sending::Unselected(transactions),
        Mode::Selected => Sending::Selected(transactions),
    };
    let recovering = Recovering::new(
        sending,
        Owner::default(),
        broker.clone(),
        store.clone(),
        dispatch.segment,
        settings,
        restarted.registry.clone(),
    );

    // Completes only with an error. A committed batch never gives an
    // unresolved proof, so then it waits until the recovery ends.
    let mut proofs = broker.proofs();
    let expiry = async {
        proofs
            .wait_for(|proofs| proofs.unresolved > 0)
            .await
            .map_err(|_| eyre!("the broker stopped"))?;
        decided(store, dispatch.segment).await?;
        broker.expire();
        pending::<()>().await;
        Ok::<(), color_eyre::Report>(())
    };
    let recover = async {
        let recovered =
            recovering.recover(&restarted.cell, restarted.segment, restarted.dedup, &timers);
        match select(pin!(recovered), pin!(expiry)).await {
            Either::Left((recovered, _)) => recovered.map(drop).map_err(|error| eyre!("{error}")),
            Either::Right((expired, _)) => expired,
        }
    };
    match timeout(GUARD, select(pin!(recover), pin!(stop))).await {
        Err(_) => bail!("the recovery never finished"),
        Ok(Either::Left((recovered, _))) => recovered?,
        Ok(Either::Right((stopped, _))) => return stopped.map(Some),
    }

    let cost = || {
        let (reads, writes) = (&store.reads, &store.writes);
        let count = |counter: &AtomicUsize| counter.load(Ordering::SeqCst);
        (count(reads), count(writes), broker.begins())
    };
    let before = cost();
    let again = recovering.recover(&restarted.cell, restarted.segment, restarted.dedup, &timers);
    again
        .await
        .map_err(|error| eyre!("the next dispatch did not recover: {error}"))?;
    ensure!(
        cost() == before,
        "the hook before the next dispatch changed the reads, writes and begins from {before:?} \
         to {:?}",
        cost()
    );
    let selected = recovering.call_limit().is_some();
    ensure!(
        selected == (store.mode == Mode::Selected),
        "a {:?} client has a call limit: {selected}",
        store.mode
    );
    Ok(None)
}

/// The decision in the row of `segment`.
async fn decided(store: &Gated, segment: SegmentKey) -> Result<Decision> {
    match DecisionWriter::open(store.inner.clone(), segment, store.limits).await? {
        (_, Pending::Decided(decision)) => Ok(decision),
        (_, Pending::Idle) => bail!("the row lost its decision before recovery finished"),
    }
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
