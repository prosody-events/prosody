//! A source partition that sends transactionally, for the commit fixtures.
//!
//! Each owner of the partition recovers the batch that an earlier owner left
//! before its first admission, and then sends over the model broker of
//! `crate::tests::transactional`. The decision store logs each decision that
//! it saves, with the promotions of the cell store at the write and at the
//! clear. A test can make the cell store reject the first stage, and can stop
//! an owner at a decision write as at a crash.

use std::future::pending;
use std::num::NonZeroU16;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use color_eyre::eyre::{Result, bail, ensure};
use parking_lot::Mutex;
use serde_json::Value;
use tokio::sync::Notify;
use uuid::Uuid;

use super::super::{Adapter, COUNT, IDENTITY, registry};
use super::{KEY, SENDS};
use crate::Topic;
use crate::consumer::middleware::deduplication::DeduplicationStore;
use crate::consumer::partition::Assignment;
use crate::consumer::partition::dispatch::Services;
use crate::coordinator::Settings;
use crate::decision::limits::Limits;
use crate::decision::store::{DecisionStore, MemoryDecisionStore, Stored};
use crate::decision::{Decision, Run, SegmentKey, Source, Stage};
use crate::error::ErrorCategory;
use crate::loader::{MemoryLoader, MessageLoader};
use crate::producer::transaction::{TransactionConfiguration, Transactions};
use crate::recovery::Recovering;
use crate::state::StateName;
use crate::state::manager::{PartitionStateManager, transactional_test_manager};
use crate::state::memory::MemoryCellStore;
use crate::state::production::sending;
use crate::state::session::{EventSession, MessageMarker};
use crate::state::tests::cell_suite::{FailingCellStore, Poison};
use crate::state::tests::support::CountingCellStore;
use crate::tests::transactional::broker::Broker;
use crate::timers::TimerManager;

/// The cell store of each owner of a selected partition: the shared cells,
/// with a poison and a count of promotions.
pub(super) type Cells = CountingCellStore<FailingCellStore<MemoryCellStore>>;

/// Where the decision store of an owner stops, as at a crash.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Stall {
    /// Before the store saves a decision. Its Kafka transaction stays open.
    Deciding,
    /// After the store saved a decision. Its Kafka transaction stays open.
    Decided,
    /// After Kafka commits, before the store clears the decision.
    Clearing,
    /// After the store clears the decision, before it returns.
    Cleared,
}

/// The timers that each owner of the partition shares, and the assignment of
/// the current owner.
pub(super) struct Shared {
    pub(super) timers: TimerManager<Adapter>,
    pub(super) assignment: Assignment,
}

impl Shared {
    /// The same timers for the next owner, which has an assignment
    /// of its own.
    pub(super) fn next(self) -> Self {
        Self {
            assignment: Assignment::default(),
            ..self
        }
    }

    /// The services of an owner whose state manager is `manager`.
    pub(super) fn services<'a, M>(&'a self, manager: &'a M) -> Services<'a, Adapter, M> {
        Services {
            timer_manager: &self.timers,
            state_manager: manager,
            assignment: &self.assignment,
        }
    }
}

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
    limits: Limits,
    log: Log,
    cells: Cells,
    /// Where the store stops, and what it notifies there.
    stalls: Option<(Stall, Arc<Notify>)>,
}

impl Decisions {
    /// An idle segment row of the partition whose cells are `cells`. It logs
    /// into `log`.
    pub(super) async fn new(cells: &Cells, log: Log) -> Result<Self> {
        Self::with_limits(cells, log, Limits::DEFAULT).await
    }

    /// Decode each recorded decision under the same limits as its writer.
    pub(super) async fn with_limits(cells: &Cells, log: Log, limits: Limits) -> Result<Self> {
        let inner = MemoryDecisionStore::default();
        inner.write(row(), Bytes::new()).await?;
        Ok(Self {
            inner,
            limits,
            log,
            cells: cells.clone(),
            stalls: None,
        })
    }

    /// The same store, which notifies `crashed` at `stall` and then never
    /// ends its write.
    pub(super) fn stalling(&self, stall: Stall, crashed: Arc<Notify>) -> Self {
        Self {
            stalls: Some((stall, crashed)),
            ..self.clone()
        }
    }

    /// The decision that the segment row holds, or `None` when it is idle.
    pub(super) async fn saved(&self) -> Result<Option<Decision>> {
        let Stored::Value(bytes) = self.inner.read(row()).await? else {
            return Ok(None);
        };
        Ok((!bytes.is_empty())
            .then(|| Decision::decode(bytes, self.limits))
            .transpose()?)
    }

    /// The state manager of one owner of the partition `segment`. It recovers
    /// the batch of an earlier owner before its first admission, and then
    /// sends transactionally over `broker`. A batch that cannot finish ends
    /// `assignment`.
    pub(super) fn owner<D: DeduplicationStore>(
        &self,
        dedup: D,
        segment: Uuid,
        broker: &Broker,
        assignment: &Assignment,
    ) -> Result<
        impl PartitionStateManager<Session: EventSession<Loader: MessageLoader<Payload = Value>>>
        + use<D>,
    > {
        self.partition(
            dedup,
            segment,
            broker,
            Some(IDENTITY.topic.into()),
            assignment,
        )
    }

    /// Runs the production selection rule for the source topic. Every case
    /// has a pool with one lease, including a client with no selected topics.
    pub(super) fn partition<D: DeduplicationStore>(
        &self,
        dedup: D,
        segment: Uuid,
        broker: &Broker,
        inputs: Option<Topic>,
        assignment: &Assignment,
    ) -> Result<
        impl PartitionStateManager<Session: EventSession<Loader: MessageLoader<Payload = Value>>>
        + use<D>,
    > {
        let limits = self.limits;
        let config = TransactionConfiguration {
            max_concurrent_transactions: NonZeroU16::MIN,
            timeout: Duration::from_secs(10),
            capacity: limits.queue(),
        };
        let settings = Settings {
            version: Arc::from("v1"),
            limits,
        };
        let registry = registry()?;
        let pool = Arc::new(Transactions::new(broker.clone(), config)?);
        let recovering = Recovering::new(
            sending(Some(&pool), inputs.as_slice(), IDENTITY.topic.into()),
            assignment.clone(),
            broker.clone(),
            self.clone(),
            row(),
            settings,
            registry.clone(),
        );
        Ok(transactional_test_manager(
            self.cells.clone(),
            dedup,
            registry,
            segment,
            (),
            MemoryLoader::<Value>::new(),
            recovering,
        ))
    }
}

impl DecisionStore for Decisions {
    type Error = <MemoryDecisionStore as DecisionStore>::Error;

    async fn read(&self, key: SegmentKey) -> Result<Stored, Self::Error> {
        self.inner.read(key).await
    }

    async fn write(&self, key: SegmentKey, bytes: Bytes) -> Result<(), Self::Error> {
        // Recovery clears an idle row before the first decision.
        let retires = bytes.is_empty() && !self.log.lock().is_empty();
        let stall = (self.stalls.as_ref()).filter(|(stall, _)| match stall {
            Stall::Clearing | Stall::Cleared => retires,
            Stall::Deciding | Stall::Decided => !bytes.is_empty(),
        });
        if let Some((Stall::Deciding | Stall::Clearing, crashed)) = stall {
            crashed.notify_one();
            pending::<()>().await;
        }
        let promotions = self.cells.promotions();
        if bytes.is_empty() {
            if let Some(last) = self.log.lock().last_mut() {
                last.cleared.get_or_insert(promotions);
            }
        } else if let Ok(decision) = Decision::decode(bytes.clone(), self.limits) {
            self.log.lock().push(Logged {
                decision,
                written: promotions,
                cleared: None,
            });
        }
        self.inner.write(key, bytes).await?;
        if let Some((Stall::Decided | Stall::Cleared, crashed)) = stall {
            crashed.notify_one();
            pending::<()>().await;
        }
        Ok(())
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

/// Checks the log of a partition over `broker`. Each Kafka transaction holds
/// a record, so a flush with no sends begins none. Each decision has one run
/// of the key.
///
/// Each batch has one Kafka commit. A batch starts at a decision that the
/// coordinator writes before its stage promotes: a promotion comes between
/// its write and its clear. A recovery that resends writes a replacement
/// before the clear, with the same source, and the batch then continues.
pub(super) fn check_log(log: &Log, broker: &Broker) -> Result<()> {
    let empty = broker.empty();
    ensure!(
        empty == 0,
        "{empty} Kafka transactions ended with no record, so a flush with no sends began one"
    );
    let log = log.lock();
    let mut batches = 0;
    for (index, logged) in log.iter().enumerate() {
        let [run] = logged.decision.runs() else {
            bail!("a decision has {} runs", logged.decision.runs().len());
        };
        ensure!(run.key.as_ref() == KEY, "a decision has the run {run:?}");
        let replaced = index.checked_sub(1).map(|earlier| &log[earlier]);
        if let Some(replaced) = replaced.filter(|replaced| replaced.cleared.is_none()) {
            let [earlier] = replaced.decision.runs() else {
                bail!("a decision has {} runs", replaced.decision.runs().len());
            };
            ensure!(
                earlier.source == run.source,
                "a replacement has the run {run:?}, expected the source of {earlier:?}"
            );
            continue;
        }
        batches += 1;
        let promoted = logged.cleared.map(|cleared| cleared > logged.written);
        ensure!(
            !matches!(run.stage, Stage::Staged { .. }) || promoted != Some(false),
            "the stage of a decision did not promote between its write and its clear: {logged:?}"
        );
    }
    let commits = broker.commits();
    ensure!(
        batches == commits,
        "{batches} decided batches for {commits} Kafka commits"
    );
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
            && run.source == Source::Messages(expected.as_slice().into())
            && run.outputs.len() == outputs,
        "a commit decided {run:?}, expected the messages {expected:?} and {outputs} records"
    );
    Ok(())
}

/// The segment row of the partition.
pub(super) fn row() -> SegmentKey {
    SegmentKey::new(SENDS.into(), 0, "commits")
}
