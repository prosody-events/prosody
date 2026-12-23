//! Many source partitions that share the transactional producers of one
//! client.
//!
//! Each lane is one source partition with its own coordinator, segment row
//! and source key. Each lane starts one call. All calls publish
//! to one destination partition. The pool lends at most `leases` producers,
//! and the client queue holds the outputs of the client limits. A lane
//! waits for a producer or for queue room before its transaction begins.

use super::super::fixture::{Fixture, GUARD};
use super::counted::Counted;
use super::dispatch::{Pool, Started, Writer, coordinator, finished, pool, start};
use super::member::{Probe, Transaction};
use super::reader::{ORDINARY, Ordinary, Reader, Seen, WARM, joined};
use super::{Case, REQUIRED};
use crate::batch::Record;
use crate::decision::SegmentKey;
use crate::decision::limits::{Budget, Limits, TRANSACTION};
use crate::decision::store::{DecisionStore, MemoryDecisionStore};
use crate::record::RecordId;
use crate::test_util::kafka::{create_topic, delete_topic};
use crate::{Offset, Topic};
use bytes::Bytes;
use color_eyre::eyre::{Report, Result, ensure};
use futures::FutureExt;
use std::num::NonZeroU16;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tokio::spawn;
use tokio::time::timeout;
use uuid::Uuid;

/// The transaction timeout of the producers.
const TIMEOUT: Duration = Duration::from_secs(60);

/// The source partitions of one run, which share one fixture, one pool and
/// one decision store.
pub(super) struct Lanes {
    /// The keyed state of every lane.
    pub(super) fixture: Fixture,
    /// The producers of every lane.
    pub(super) pool: Pool,
    /// The producer reports of `pool`.
    pub(super) probe: Arc<Probe>,
    /// The destination of every output.
    topic: Topic,
    /// The batch limits of every lane.
    limits: Limits,
    /// The decision rows of every lane.
    store: MemoryDecisionStore,
    /// The group of the segment of each lane.
    group: String,
    /// The handler calls of every lane.
    calls: Arc<AtomicUsize>,
}

/// Each lane sends one call. In the saturated run, the first two lanes
/// keep their commits open until the third lane waits for queue space.
#[derive(Clone, Copy)]
pub(super) enum Workload {
    Contention,
    Saturated,
}

impl Lanes {
    /// Lanes under the call limit `call` that share `leases` producers and
    /// publish to `destination`.
    pub(super) fn new(leases: NonZeroU16, call: Budget, destination: &str) -> Result<Self> {
        let limits = Limits::new(call)?;
        let probe = Arc::new(Probe::default());
        Ok(Self {
            fixture: Fixture::new(&format!("tx_lanes_{}", Uuid::new_v4().simple()))?,
            pool: pool(limits, TIMEOUT, leases, &probe)?,
            probe,
            topic: Topic::from(destination),
            limits,
            store: MemoryDecisionStore::default(),
            group: Uuid::new_v4().to_string(),
            calls: Arc::new(AtomicUsize::new(0)),
        })
    }

    /// Starts one call of `records` outputs in lane `lane`. The lane has its
    /// own idle segment row, source key `source-{lane}` and event.
    pub(super) async fn start(&self, lane: usize, records: usize) -> Result<Started> {
        let decisions = Counted::new(self.store.clone());
        let segment = SegmentKey::new("test-topic".into(), i32::try_from(lane)?, &self.group);
        decisions.write(segment, Bytes::new()).await?;
        let coordinator = coordinator(self.limits, self.pool.clone(), &decisions, segment).await?;
        let writer = Writer {
            destination: self.topic,
            case: Case {
                records,
                pad: 0,
                rest: 0,
                call: self.limits.call(),
            },
            lane,
            calls: self.calls.clone(),
        };
        let event = u128::try_from(lane)? + 1;
        let key = format!("source-{lane}");
        start(&self.fixture, coordinator, writer, &key, event).await
    }

    /// The handler calls of every lane.
    pub(super) fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

impl Workload {
    /// The report name, call limit and number of records per lane.
    pub(super) fn settings(self) -> (&'static str, Budget, &'static [usize]) {
        const HALF: usize = REQUIRED.records / 2;
        match self {
            // All 100 lanes fit in the queue. Only the lease count limits them.
            Self::Contention => ("contention", TRANSACTION, &[64; 100]),
            Self::Saturated => ("saturated", REQUIRED, &[HALF, HALF, REQUIRED.records]),
        }
    }
}

/// What the lanes of one run observed.
#[derive(Debug)]
pub(super) struct Contended {
    /// The handler calls of every lane.
    pub(super) calls: usize,
    /// The transactions that ended, in end order.
    pub(super) transactions: Vec<Transaction>,
    /// The time from the start of the lanes to the begin of each
    /// transaction: the wait for a producer and for queue room.
    pub(super) waits: Vec<Duration>,
    /// For each lane, the time from its start to the read of its last output.
    pub(super) visible: Vec<Duration>,
    /// The committed records of the destination.
    pub(super) read: Vec<Seen>,
    /// The committed source offset of each lane.
    pub(super) sources: Vec<Option<Offset>>,
}

/// Run the workload on a fresh topic. Delete the topic on every path.
pub(super) async fn contend(leases: NonZeroU16, workload: Workload) -> Result<Contended> {
    let destination = format!("tx-workload-lanes-{}", Uuid::new_v4());
    create_topic(&destination, 1).await?;
    let contended = Box::pin(lanes_on(leases, workload, &destination)).await;
    delete_topic(&destination).await?;
    contended
}

/// The run of [`contend`] on its destination topic.
async fn lanes_on(leases: NonZeroU16, workload: Workload, destination: &str) -> Result<Contended> {
    let (_, call, lanes) = workload.settings();
    let reader = Reader::open(destination)?;
    let ordinary = Ordinary::new()?;
    ordinary.send(destination, WARM).await?;
    reader.until(WARM, 1).await?;
    let total = lanes.iter().sum::<usize>();
    let read = spawn(async move { reader.until(ORDINARY, total + 1).await });

    let run = Lanes::new(leases, call, destination)?;
    let started = Instant::now();
    let mut running = Vec::with_capacity(lanes.len());
    let mut launch = async |lane, records| {
        let begun = Instant::now();
        let Started {
            handle, tracker, ..
        } = run.start(lane, records).await?;
        running.push((begun, handle, tracker));
        Ok::<_, Report>(())
    };
    match workload {
        Workload::Contention => {
            for (lane, &records) in lanes.iter().enumerate() {
                launch(lane, records).await?;
            }
        }
        Workload::Saturated => {
            let first = run.probe.hold_commit();
            launch(0, lanes[0]).await?;
            timeout(GUARD, run.probe.committing()).await?;
            let second = run.probe.hold_commit();
            launch(1, lanes[1]).await?;
            timeout(GUARD, run.probe.committing()).await?;

            // The probe must wait even before the large reservation starts.
            let probe = [Record::new(run.topic, "probe", None, RecordId::fresh())];
            ensure!(
                run.pool
                    .reserve(&probe)
                    .now_or_never()
                    .transpose()?
                    .is_none(),
                "the held calls left room for another record"
            );
            launch(2, lanes[2]).await?;
            ensure!(
                timeout(GUARD, run.pool.waited(2)).await?,
                "the probe and the large call must both wait"
            );
            first.send(())?;
            second.send(())?;
        }
    }

    let mut starts = Vec::with_capacity(running.len());
    let mut sources = Vec::with_capacity(running.len());
    for (begun, handle, tracker) in running {
        finished(handle).await?;
        starts.push(begun);
        sources.push(tracker.shutdown().await);
    }
    // The ordinary record follows every transaction, so the reader stops at
    // it even when no transaction committed.
    ordinary.send(destination, ORDINARY).await?;
    let mut read = joined(read).await?;
    read.retain(|seen| seen.key != ORDINARY);

    let visible = starts
        .iter()
        .enumerate()
        .map(|(lane, begun)| {
            let prefix = format!("out-{lane}-");
            let last = read.iter().filter(|seen| seen.key.starts_with(&prefix));
            last.map(|seen| seen.at.saturating_duration_since(*begun))
                .max()
                .unwrap_or_default()
        })
        .collect();
    let transactions = run.probe.ended();
    let waits = transactions
        .iter()
        .map(|transaction| transaction.begun.saturating_duration_since(started))
        .collect();
    Ok(Contended {
        calls: run.calls(),
        transactions,
        waits,
        visible,
        read,
        sources,
    })
}

/// The `q` quantile of `values` by nearest rank, or zero when it is empty.
pub(super) fn quantile(values: &[Duration], q: usize) -> Duration {
    let mut sorted = values.to_vec();
    sorted.sort_unstable();
    let rank = sorted
        .len()
        .saturating_mul(q)
        .div_ceil(100)
        .saturating_sub(1);
    sorted.get(rank).copied().unwrap_or_default()
}
