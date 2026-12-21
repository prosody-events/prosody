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

use super::broker::{Broker, Owner};
use super::dispatch::{Dispatch, EVENT, Setup, TOPIC, WINDOW};
use super::fixture::{GUARD, INDEX, LEDGER};
use super::oracle::expect;
use super::probes::{Decisions, Lost};
use crate::coordinator::Settings;
use crate::decision::limits::{Budget, Limits, TRANSACTION};
use crate::decision::store::{DecisionStore, DecisionWriter, Pending};
use crate::decision::{Decision, Destination, SegmentKey, TopicId};
use crate::producer::transaction::{TransactionConfiguration, Transactions};
use crate::recovery::Recovering;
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
    writes: Arc<AtomicUsize>,
    hold: Arc<RwLock<()>>,
    writing: Arc<Notify>,
}

impl Gated {
    /// A store over `inner`.
    fn over(inner: Decisions) -> Self {
        Self {
            inner,
            writes: Arc::default(),
            hold: Arc::default(),
            writing: Arc::default(),
        }
    }
}

impl DecisionStore for Gated {
    type Error = Lost;

    async fn read(&self, key: SegmentKey) -> Result<Option<Bytes>, Lost> {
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
            restart(crash, interrupt)
                .await
                .map_err(|error| eyre!("crash {crash:?}, interrupt {interrupt:?}: {error:#}"))?;
        }
        Ok(())
    })
}

/// A row that no batch can explain stops recovery before any change: a
/// missing row, damaged bytes, an unsupported format, a decision of another
/// dedup version, or a decision over the limits of the client. The row keeps
/// its bytes, and the next owner with the expected row finishes the batch.
#[test]
fn a_recovery_stops_on_evidence_it_cannot_use() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        let name = "tx_restart_stops";
        let broker = Broker::default();
        let setup = Setup {
            gated: &[LEDGER, INDEX],
            ..Setup::new(name, broker.clone())
        };
        let call = setup.call();
        let mut dispatch = Dispatch::start(setup).await?;
        stop_at(&dispatch, Crash::Decided).await?;
        let owner = broker.restarted();
        dispatch.handle.abort();
        drop((&mut dispatch.handle).await);

        let segment = dispatch.segment;
        let Some(saved) = dispatch.decisions.read(segment).await? else {
            bail!("the first owner saved no decision");
        };
        stops(&dispatch, &owner, &saved).await?;

        let store = Gated::over(dispatch.decisions.clone());
        let never = pending::<Result<()>>();
        recover(
            &dispatch,
            &owner,
            &store,
            &format!("{name}_last"),
            VERSION,
            never,
        )
        .await?;
        let state = expect([&call]);
        let committed = dispatch.fixture.committed(state.keys()).await?;
        ensure!(
            committed == state,
            "the committed state is {committed:?}, not {state:?}"
        );
        ensure!(
            dispatch.fixture.recorded(EVENT).await?,
            "the event has no dedup record"
        );
        Ok(())
    })
}

/// Recovers `saved`, the decision of `dispatch`, from rows that no batch can
/// explain, and checks that each recovery stops without a write.
async fn stops(dispatch: &Dispatch, owner: &Broker, saved: &Bytes) -> Result<()> {
    let segment = dispatch.segment;
    let mut unsupported = saved.to_vec();
    if let Some(format) = unsupported.first_mut() {
        *format = 99;
    }
    let rows: [(&str, Option<Bytes>, &str, &str); 6] = [
        ("missing", None, VERSION, "the segment row is missing"),
        (
            "truncated",
            Some(saved.slice(..saved.len() / 2)),
            VERSION,
            "the batch decision ends inside a field",
        ),
        (
            "unsupported",
            Some(unsupported.into()),
            VERSION,
            "the batch decision has format 99",
        ),
        (
            "trailing",
            Some([&saved[..], &[0]].concat().into()),
            VERSION,
            "the batch decision has 1 bytes after its last field",
        ),
        (
            "version",
            Some(saved.clone()),
            "v2",
            "the decided batch uses dedup version v1",
        ),
        (
            "limits",
            Some(wider(saved)?),
            VERSION,
            "more than the limit of 65536",
        ),
    ];
    for (case, row, version, reason) in rows {
        let store = Gated::over(Decisions::new(Owner::default()));
        if let Some(row) = &row {
            store.inner.write(segment, row.clone()).await?;
        }
        let never = pending::<Result<()>>();
        let name = format!("tx_restart_stops_{case}");
        let Err(error) = recover(dispatch, owner, &store, &name, version, never).await else {
            bail!("{case}: the recovery did not stop");
        };
        ensure!(
            format!("{error:#}").contains(reason),
            "{case}: the recovery stopped with {error:#}, not {reason}"
        );
        let writes = store.writes.load(Ordering::SeqCst);
        ensure!(
            writes == 0,
            "{case}: the stopped recovery wrote the row {writes} times"
        );
        let kept = store.inner.read(segment).await?;
        ensure!(kept == row, "{case}: the stopped recovery changed the row");
    }
    Ok(())
}

/// `saved` with 2,100 copies of its first output, which take more than
/// 64 KiB. Only a client whose call
/// limit allows 10,000 records writes it. The default limits reject it.
fn wider(saved: &Bytes) -> Result<Bytes> {
    let large = Limits::new(Budget {
        records: 10_000,
        bytes: TRANSACTION.bytes,
    })?;
    let decision = Decision::decode(saved.clone(), Limits::DEFAULT)?;
    let mut runs = decision.runs().to_vec();
    let Some(run) = runs.first_mut() else {
        bail!("the decision has no run");
    };
    let Some(&output) = run.outputs.first() else {
        bail!("the first run has no output");
    };
    run.outputs = vec![output; 2_100];
    let wide = Decision::new(
        decision.batch(),
        decision.version().clone(),
        decision.deadline(),
        runs,
        large,
    )?;
    Ok(wide.encode())
}

/// Runs the first owner until `crash`. With `interrupt`, the next owner
/// crashes in its recovery there. The last owner then recovers the batch.
async fn restart(crash: Crash, interrupt: Option<Interrupt>) -> Result<()> {
    let name = format!("tx_restart_{crash:?}_{interrupt:?}").to_lowercase();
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
    let setup = Setup {
        gated,
        ..Setup::new(&name, broker.clone())
    };
    let call = setup.call();
    let mut dispatch = Dispatch::start(setup).await?;
    stop_at(&dispatch, crash).await?;

    // The crash: the producers of the first owner die, and its task stops.
    let mut owner = broker.restarted();
    dispatch.handle.abort();
    drop((&mut dispatch.handle).await);
    drop(commits);

    let store = Gated::over(dispatch.decisions.clone());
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
    let (_, pending) = DecisionWriter::open(store.inner, dispatch.segment, Limits::DEFAULT).await?;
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
/// The owner derives dedup ids with `version`. When `stop` completes first,
/// the recovery stops as at a crash, and the function returns what `stop`
/// returned. Otherwise the recovery must succeed, and the function returns
/// `None`.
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
    let limits = Limits::DEFAULT;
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
    let recovering = Recovering::new(
        Arc::new(Transactions::new(broker.clone(), config)?),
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
        Ok(Either::Left((recovered, _))) => recovered.map(|()| None),
        Ok(Either::Right((stopped, _))) => stopped.map(Some),
    }
}

/// The decision in the row of `segment`.
async fn decided(store: &Gated, segment: SegmentKey) -> Result<Decision> {
    match DecisionWriter::open(store.inner.clone(), segment, Limits::DEFAULT).await? {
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
