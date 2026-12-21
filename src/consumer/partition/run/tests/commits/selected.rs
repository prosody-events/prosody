//! A source partition that sends transactionally, for the commit fixtures.
//!
//! The coordinator of the partition sends over the model broker of
//! `crate::tests::transactional`. Its decision store logs each decision that
//! it saves, with the promotions of the cell store at the write and at the
//! clear. A test can make the cell store reject the first stage.

use std::sync::Arc;

use bytes::Bytes;
use color_eyre::eyre::{Result, ensure, eyre};
use parking_lot::Mutex;
use serde_json::Value;
use uuid::Uuid;

use super::super::{COUNT, registry};
use super::{KEY, SENDS};
use crate::consumer::middleware::deduplication::DeduplicationStore;
use crate::coordinator::Coordinator;
use crate::decision::limits::Limits;
use crate::decision::store::{DecisionStore, MemoryDecisionStore, Stored};
use crate::decision::{Decision, Run, SegmentKey, Source, Stage};
use crate::error::ErrorCategory;
use crate::loader::{MemoryLoader, MessageLoader};
use crate::state::StateName;
use crate::state::manager::{PartitionStateManager, transactional_test_manager};
use crate::state::memory::MemoryCellStore;
use crate::state::session::{EventSession, MessageMarker};
use crate::state::tests::cell_suite::{FailingCellStore, Poison};
use crate::state::tests::support::CountingCellStore;
use crate::tests::transactional::broker::{Broker, Owner, coordinator};

/// The recovery window of the coordinator, in seconds.
pub(super) const WINDOW: u32 = 600;

/// The cell store of each owner of a selected partition: the shared cells,
/// with a poison and a count of promotions.
pub(super) type Cells = CountingCellStore<FailingCellStore<MemoryCellStore>>;

/// A decision that the coordinator saved.
#[derive(Debug)]
pub(super) struct Logged {
    pub(super) decision: Decision,
    /// The promotions of the cell store when the write started.
    written: usize,
    /// The promotions of the cell store when the clear started, or `None`
    /// while the decision stays.
    cleared: Option<usize>,
}

/// The decisions of the partition, in write order.
pub(super) type Log = Arc<Mutex<Vec<Logged>>>;

/// The decision store of the partition. It logs each decision that it
/// saves and each clear, with the promotions of `cells` at that write.
#[derive(Clone)]
pub(super) struct Decisions {
    inner: MemoryDecisionStore,
    log: Log,
    cells: Cells,
}

impl Decisions {
    /// An idle segment row of the partition whose cells are `cells`. It logs
    /// into `log`.
    pub(super) async fn new(cells: &Cells, log: Log) -> Result<Self> {
        let inner = MemoryDecisionStore::default();
        inner.write(row(), Bytes::new()).await?;
        Ok(Self {
            inner,
            log,
            cells: cells.clone(),
        })
    }

    /// The decision that the segment row holds, or `None` when it is idle.
    pub(super) async fn saved(&self) -> Result<Option<Decision>> {
        let Stored::Value(bytes) = self.inner.read(row()).await? else {
            return Ok(None);
        };
        Ok((!bytes.is_empty())
            .then(|| Decision::decode(bytes, Limits::DEFAULT))
            .transpose()?)
    }
}

impl DecisionStore for Decisions {
    type Error = <MemoryDecisionStore as DecisionStore>::Error;

    async fn read(&self, key: SegmentKey) -> Result<Stored, Self::Error> {
        self.inner.read(key).await
    }

    async fn write(&self, key: SegmentKey, pending: Bytes) -> Result<(), Self::Error> {
        let promotions = self.cells.promotions();
        if pending.is_empty() {
            if let Some(last) = self.log.lock().last_mut() {
                last.cleared.get_or_insert(promotions);
            }
        } else if let Ok(decision) = Decision::decode(pending.clone(), Limits::DEFAULT) {
            self.log.lock().push(Logged {
                decision,
                written: promotions,
                cleared: None,
            });
        }
        self.inner.write(key, pending).await
    }
}

/// The cells of a selected partition over `raw`, which outlive each owner.
/// When `rejects`, the store rejects the first stage of the count collection
/// as `Permanent`.
pub(super) fn cells(raw: &MemoryCellStore, rejects: bool) -> Result<Cells> {
    let stage = Poison::WriteProvisional(StateName::try_new(COUNT)?, ErrorCategory::Permanent);
    let poison = rejects.then(|| Poison::Limited(Box::new(stage), 1));
    let failing = FailingCellStore::with_handle(raw.clone(), Arc::new(Mutex::new(poison)));
    Ok(CountingCellStore::new(failing))
}

/// The state manager of one owner of the partition `segment`, over `cells`
/// and the decisions of `decisions`. Its partition sends transactionally over
/// `broker`.
pub(super) async fn owner<D: DeduplicationStore>(
    cells: &Cells,
    dedup: D,
    segment: Uuid,
    broker: &Broker,
    decisions: Decisions,
) -> Result<impl PartitionStateManager<Session: EventSession<Loader: MessageLoader<Payload = Value>>>>
{
    let coordinator: Coordinator<Broker, Owner, Decisions> = coordinator(
        broker,
        Owner::default(),
        decisions,
        row(),
        SENDS,
        WINDOW,
        Limits::DEFAULT,
    )
    .await?;
    Ok(transactional_test_manager(
        cells.clone(),
        dedup,
        registry()?,
        segment,
        (),
        MemoryLoader::<Value>::new(),
        coordinator,
    ))
}

/// Checks the log of a partition over `broker`. Each Kafka transaction holds
/// a record, so a flush with no sends begins none. Each Kafka commit has its
/// decision, and each decision has one run of the key. Each decision of a
/// staged run is written before its stage promotes: a promotion comes between
/// its write and its clear.
pub(super) fn check_log(log: &Log, broker: &Broker) -> Result<()> {
    let empty = broker.empty();
    ensure!(
        empty == 0,
        "{empty} Kafka transactions ended with no record, so a flush with no sends began one"
    );
    let commits = broker.commits();
    let log = log.lock();
    ensure!(
        log.len() == commits,
        "{} decisions for {commits} Kafka commits",
        log.len()
    );
    for logged in log.iter() {
        let [run] = logged.decision.runs() else {
            return Err(eyre!(
                "a decision has {} runs",
                logged.decision.runs().len()
            ));
        };
        ensure!(run.key.as_ref() == KEY, "a decision has the run {run:?}");
        let promoted = logged.cleared.map(|cleared| cleared > logged.written);
        ensure!(
            !matches!(run.stage, Stage::Staged { .. }) || promoted != Some(false),
            "a decision was written after the promotion of its stage: {logged:?}"
        );
    }
    Ok(())
}

/// Checks that `run` names exactly the messages `named` of `ids`, as the
/// completed calls of a context commit, with `outputs` records.
pub(super) fn check_commit_run(
    run: &Run,
    ids: &[Uuid],
    named: impl Iterator<Item = usize>,
    outputs: usize,
) -> Result<()> {
    let expected: Vec<MessageMarker> = named.map(|index| MessageMarker::new(ids[index])).collect();
    ensure!(
        run.key.as_ref() == KEY
            && run.source == Source::Messages(expected.clone())
            && run.outputs.len() == outputs,
        "a commit decided {run:?}, expected the messages {expected:?} and {outputs} records"
    );
    Ok(())
}

/// The segment row of the partition.
pub(super) fn row() -> SegmentKey {
    SegmentKey::new(SENDS.into(), 0, "commits")
}
