//! A source partition that sends transactionally, for the commit fixtures.
//!
//! The coordinator of the partition sends over the model broker of
//! `crate::tests::transactional`. Its decision store logs each decision
//! that it saves, with the committed count at that write.

use std::sync::Arc;

use bytes::Bytes;
use color_eyre::eyre::{Result, ensure, eyre};
use parking_lot::Mutex;
use serde_json::Value;
use uuid::Uuid;

use super::super::{COUNT, registry};
use super::{KEY, SENDS};
use crate::Key;
use crate::consumer::middleware::deduplication::DeduplicationStore;
use crate::consumer::middleware::tests::test_support::committed_json_value;
use crate::coordinator::Coordinator;
use crate::decision::limits::Limits;
use crate::decision::store::{DecisionStore, MemoryDecisionStore, Stored};
use crate::decision::{Decision, Run, SegmentKey, Source};
use crate::loader::{MemoryLoader, MessageLoader};
use crate::state::StateKey;
use crate::state::manager::{PartitionStateManager, transactional_test_manager};
use crate::state::memory::MemoryCellStore;
use crate::state::session::{EventSession, MessageMarker};
use crate::tests::transactional::broker::{Broker, Owner, coordinator};

/// The recovery window of the coordinator, in seconds.
pub(super) const WINDOW: u32 = 600;

/// A decision that the coordinator saved.
#[derive(Debug)]
pub(super) struct Logged {
    pub(super) decision: Decision,
    /// The committed count of the key when the write started.
    pub(super) count: Result<Option<Value>>,
}

/// The decisions of the partition, in write order.
pub(super) type Log = Arc<Mutex<Vec<Logged>>>;

/// The decision store of the partition. It logs each decision that it
/// saves, and it reads the committed count of the key first.
#[derive(Clone)]
pub(super) struct Decisions {
    inner: MemoryDecisionStore,
    log: Log,
    raw: MemoryCellStore,
    state: StateKey,
}

impl Decisions {
    /// An idle segment row of the partition whose cells are `raw` and whose
    /// state segment is `segment`. It logs into `log`.
    pub(super) async fn new(raw: &MemoryCellStore, segment: Uuid, log: Log) -> Result<Self> {
        let inner = MemoryDecisionStore::default();
        inner.write(row(), Bytes::new()).await?;
        Ok(Self {
            inner,
            log,
            raw: raw.clone(),
            state: StateKey::new(segment, Key::from(KEY)),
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
        if !pending.is_empty() {
            let count = committed_json_value(&self.raw, self.state.clone(), COUNT).await;
            let decision = Decision::decode(pending.clone(), Limits::DEFAULT);
            if let Ok(decision) = decision {
                self.log.lock().push(Logged { decision, count });
            }
        }
        self.inner.write(key, pending).await
    }
}

/// The state manager of one owner of the partition `segment`, over the cells
/// of `raw` and the decisions of `decisions`. Its partition sends
/// transactionally over `broker`.
pub(super) async fn owner<D: DeduplicationStore>(
    raw: &MemoryCellStore,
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
        raw.clone(),
        dedup,
        registry()?,
        segment,
        (),
        MemoryLoader::<Value>::new(),
        coordinator,
    ))
}

/// Checks the log of a partition that published `commits` Kafka
/// transactions. Each decision has one run of the key with at least one
/// record, so an empty flush adds no transaction. Each transaction has its
/// decision. The first decision comes before every promotion, so the count
/// has no committed value at its write.
pub(super) fn check_log(log: &Log, commits: usize) -> Result<()> {
    let log = log.lock();
    ensure!(
        log.len() == commits,
        "{} decisions for {commits} Kafka transactions",
        log.len()
    );
    for Logged { decision, .. } in log.iter() {
        let [run] = decision.runs() else {
            return Err(eyre!("a decision has {} runs", decision.runs().len()));
        };
        ensure!(
            run.key.as_ref() == KEY && !run.outputs.is_empty(),
            "a decision has the run {run:?}"
        );
    }
    if let Some(Logged { count, .. }) = log.first() {
        let count = count.as_ref().map_err(|error| eyre!("{error}"))?;
        ensure!(
            count.is_none(),
            "the first decision came after a promotion of the count {count:?}"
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
