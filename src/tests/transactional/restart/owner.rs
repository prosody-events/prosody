//! The recovering owner of the restart tests: its decision store, its
//! producer and timer store, and the recovery it runs.

use super::super::broker::{Broker, Owner};
use super::super::dispatch::{Dispatch, TOPIC, WINDOW};
use super::super::fixture::GUARD;
use super::super::probes::{Decisions, Lost};
use super::decided;
use crate::consumer::partition::ShutdownPhase;
use crate::coordinator::{Settings, Transactional};
use crate::decision::limits::{Budget, Limits};
use crate::decision::store::{DecisionStore, Stored};
use crate::decision::{Destination, SegmentKey};
use crate::producer::transaction::{TransactionConfiguration, Transactions};
use crate::recovery::{Recovering, Sending};
use crate::state::manager::Recover;
use crate::telemetry::Telemetry;
use crate::timers::duration::CompactDuration;
use crate::timers::store::adapter::TableAdapter;
use crate::timers::store::memory::{InMemoryTriggerStore, memory_store};
use crate::timers::store::{Segment, SegmentVersion};
use crate::timers::test_support::{setup_timer_manager_with_store, test_segment};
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

/// The timer store of a partition.
pub(super) type Triggers = TableAdapter<InMemoryTriggerStore>;

/// The producer of a recovering client.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Mode {
    /// The client has no producer.
    NoProducer,
    /// The handlers of the partition send through the ordinary producer.
    Unselected,
    /// The handlers of the partition send transactionally.
    Selected,
}

/// The decision store of a recovering owner. It counts the writes that
/// reach the store, and a test can hold each write.
#[derive(Clone)]
pub(super) struct Gated {
    pub(super) inner: Decisions,
    /// The limits of the client that owns the row.
    pub(super) limits: Limits,
    /// The producer of the client that owns the row.
    pub(super) mode: Mode,
    /// The transactional capacity of the client: the queue of its limits,
    /// or a smaller one.
    pub(super) capacity: Budget,
    /// The timer store of the partition. It holds the segment version.
    pub(super) triggers: Triggers,
    /// The ownership of the partition. A test revokes it.
    pub(super) owner: Owner,
    /// The transactional producers of the client, when the client also
    /// sends for other partitions. Otherwise each recovery has its own.
    pub(super) client: Option<Arc<Transactions<Broker>>>,
    pub(super) reads: Arc<AtomicUsize>,
    pub(super) writes: Arc<AtomicUsize>,
    pub(super) hold: Arc<RwLock<()>>,
    pub(super) writing: Arc<Notify>,
}

impl Gated {
    /// A store over `inner`, for a selected client with `limits`.
    pub(super) fn over(inner: Decisions, limits: Limits) -> Self {
        Self {
            inner,
            limits,
            mode: Mode::Selected,
            triggers: triggers(SegmentVersion::V5),
            capacity: limits.queue(),
            owner: Owner::default(),
            client: None,
            reads: Arc::default(),
            writes: Arc::default(),
            hold: Arc::default(),
            writing: Arc::default(),
        }
    }

    /// The transactional producers of a client over `broker`, with the
    /// capacity of this store and at most `producers` at once.
    pub(super) fn producers(
        &self,
        broker: &Broker,
        producers: NonZeroU16,
    ) -> Result<Arc<Transactions<Broker>>> {
        let config = TransactionConfiguration {
            max_concurrent_transactions: producers,
            timeout: Duration::from_secs(10),
            capacity: self.capacity,
        };
        Ok(Arc::new(Transactions::new(broker.clone(), config)?))
    }
}

impl DecisionStore for Gated {
    type Error = Lost;

    async fn read(&self, key: SegmentKey) -> Result<Stored, Lost> {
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

/// Recovers the batch of `dispatch` as the owner that sees `broker`, with
/// the cache of its cell store in the fjall keyspace `name`. When the open
/// transaction gives an unresolved proof, the test checks that the row keeps
/// its decision and then lets Kafka abort the transaction.
///
/// The owner derives dedup ids with `version`, and has the producer of the
/// mode of `store`. It owns the partition until a test revokes the owner of
/// `store`. When `stop` completes first, the recovery stops as at a
/// crash. The function then returns what `stop` returned, and the client of
/// the stopped recovery. Otherwise the recovery must succeed, and the
/// function returns `None`.
///
/// After a success, the function calls the hook once more, as before the
/// next dispatch. That call must read no row, write no row and begin no
/// transaction. Only a selected client then sends transactionally.
pub(super) async fn recover<H>(
    dispatch: &Dispatch,
    broker: &Broker,
    store: &Gated,
    name: &str,
    version: &str,
    stop: impl Future<Output = Result<H>>,
) -> Result<Option<(H, Arc<Transactions<Broker>>)>> {
    let restarted = dispatch.fixture.restarted(name)?;
    let (_timers, timers, _shutdown) = setup_timer_manager_with_store(
        store.triggers.clone(),
        ShutdownPhase::default(),
        &Telemetry::new(),
    )
    .await?;
    let limits = store.limits;
    let settings = Settings {
        destinations: Arc::from([Destination { name: TOPIC.into() }]),
        version: Arc::from(version),
        window: CompactDuration::new(WINDOW),
        limits,
    };
    let transactions = match &store.client {
        Some(client) => client.clone(),
        None => store.producers(broker, NonZeroU16::MIN)?,
    };
    let sending = match store.mode {
        Mode::NoProducer => Sending::NoProducer,
        Mode::Unselected => Sending::Unselected(transactions.clone()),
        Mode::Selected => Sending::Selected(transactions.clone()),
    };
    let recovering = Recovering::new(
        sending,
        store.owner.clone(),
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
        Ok(Either::Right((stopped, _))) => {
            return stopped.map(|held| Some((held, transactions)));
        }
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

/// A timer store whose segment has `version`.
pub(super) fn triggers(version: SegmentVersion) -> Triggers {
    memory_store(Segment {
        version,
        ..test_segment("tx-restart", 300_u32)
    })
}
