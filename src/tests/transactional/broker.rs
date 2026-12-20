//! A model of the Kafka transactions of the publish and restart tests.
//!
//! The log holds each record that a producer enqueued, with the state of its
//! transaction. A commit makes the records of the transaction visible to a
//! `read_committed` reader, and an abort hides them. The model counts each
//! commit request, so a test sees a commit that comes too early even before a
//! reader could see its records. A test can hold each abort and each commit.
//!
//! A restart kills the producers of the earlier owner: their later calls
//! change nothing, as after a crash. Their open transactions stay open until
//! [`Broker::expire`], as until the transaction timeout of Kafka. Each owner
//! has its own source system and its own partitioner, so a send that builds
//! its record again from the current owner changes the record.
//!
//! The broker also proves the outcome of a decision from its log, as the
//! outcome reader does from the brokers.

use crate::batch::{EnqueueError, Record};
use crate::decision::{Decision, RecordFingerprint, SegmentKey};
use crate::loader::{At, Outcome, OutcomeError, RawRecord, Reason};
use crate::producer::transaction::{Factory, Failure, Member, Ownership, SendError};
use crate::record::{RECORD_ID_HEADER, RecordId};
use crate::recovery::Prove;
use crate::{Key, Offset, Partition, SOURCE_SYSTEM_HEADER, Topic};
use parking_lot::Mutex;
use rdkafka::error::{KafkaError, KafkaResult};
use std::future::{Future, pending};
use std::mem::take;
use std::str::from_utf8;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::{Notify, OwnedRwLockWriteGuard, RwLock, watch};
use tokio::time::sleep;
use tracing::Span;
use xxhash_rust::xxh3::xxh3_64;

/// The partitions of each topic.
const PARTITIONS: usize = 3;

/// A record as a reader sees it: its topic, its key, and its payload.
pub(super) type Seen = (Topic, Key, Option<Box<[u8]>>);

/// The broker of the test, as one owner sees it. Clones share the log.
#[derive(Clone)]
pub(super) struct Broker {
    log: Arc<Log>,
    /// The owner generation. The producers of an earlier generation are dead.
    epoch: usize,
    /// The source system of the records of this owner.
    source: Arc<str>,
}

#[derive(Default)]
struct Log {
    /// The time from the enqueue of a record to its delivery.
    delay: Duration,
    /// The commit requests that reached the broker.
    commits: AtomicUsize,
    /// The aborts that ended.
    aborts: AtomicUsize,
    /// Each abort waits to read it. A test holds its write lock to stop
    /// them.
    hold: Arc<RwLock<()>>,
    /// Each commit waits to read it before it applies. A test holds its
    /// write lock to stop them.
    hold_commits: Arc<RwLock<()>>,
    /// Each commit waits to read it after it applies, before it returns.
    hold_returns: Arc<RwLock<()>>,
    /// Notified when an abort starts.
    aborting: Notify,
    /// Notified when a commit starts.
    committing: Notify,
    /// Notified when a commit applied.
    committed: Notify,
    /// Each record that a producer enqueued, in enqueue order.
    entries: Mutex<Vec<Entry>>,
    /// The entries that a `read_committed` reader sees, in commit order.
    visible: Mutex<Vec<usize>>,
    /// The next offset of each partition.
    next: Mutex<[Offset; PARTITIONS]>,
    /// The current owner generation.
    epoch: AtomicUsize,
    /// Counts each change of a transaction state, so a proof can wait.
    changes: watch::Sender<u64>,
    /// The proofs so far.
    proofs: watch::Sender<Proofs>,
}

/// The proofs that the broker answered.
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct Proofs {
    /// Every proof.
    pub(super) total: usize,
    /// The proofs that found an open transaction.
    pub(super) unresolved: usize,
}

/// One enqueued record.
struct Entry {
    raw: RawRecord,
    offset: Offset,
    /// The generation of the producer that sent it.
    epoch: usize,
    state: State,
}

/// The state of the transaction of a record.
#[derive(Clone, Copy, PartialEq, Eq)]
enum State {
    Open,
    Committed,
    Aborted,
}

/// A producer of the broker. It holds the entries of its open transaction.
pub(super) struct Producer {
    broker: Broker,
    open: Mutex<Vec<usize>>,
}

/// The owner of the source partition. It never loses the partition.
#[derive(Clone, Copy)]
pub(super) struct Owner;

impl Default for Broker {
    fn default() -> Self {
        Self::delayed(Duration::ZERO)
    }
}

impl Broker {
    /// A broker that delivers each record `delay` after its enqueue.
    pub(super) fn delayed(delay: Duration) -> Self {
        Self {
            log: Arc::new(Log {
                delay,
                ..Log::default()
            }),
            epoch: 0,
            source: Arc::from("owner-0"),
        }
    }

    /// The broker as the next owner sees it. Every producer of an earlier
    /// owner is dead from now on.
    pub(super) fn restarted(&self) -> Self {
        let epoch = self.log.epoch.fetch_add(1, Ordering::SeqCst) + 1;
        Self {
            log: self.log.clone(),
            epoch,
            source: Arc::from(format!("owner-{epoch}")),
        }
    }

    /// Aborts each open transaction of a dead producer, as Kafka does after
    /// its transaction timeout.
    pub(super) fn expire(&self) {
        let current = self.log.epoch.load(Ordering::SeqCst);
        for entry in self.log.entries.lock().iter_mut() {
            if entry.state == State::Open && entry.epoch < current {
                entry.state = State::Aborted;
            }
        }
        self.log.changes.send_modify(|changes| *changes += 1);
    }

    /// The count of the commit requests so far.
    pub(super) fn commits(&self) -> usize {
        self.log.commits.load(Ordering::SeqCst)
    }

    /// The records that a `read_committed` reader sees.
    pub(super) fn visible(&self) -> Vec<Seen> {
        let raw = self.committed();
        raw.into_iter()
            .map(|raw| {
                let key = raw.key.as_deref().map(String::from_utf8_lossy);
                let key = key.as_deref().unwrap_or_default();
                (raw.topic, Key::from(key), raw.payload)
            })
            .collect()
    }

    /// The raw records that a `read_committed` reader sees, in commit order.
    pub(super) fn committed(&self) -> Vec<RawRecord> {
        let entries = self.log.entries.lock();
        let visible = self.log.visible.lock();
        visible
            .iter()
            .filter_map(|&index| entries.get(index))
            .map(|entry| entry.raw.clone())
            .collect()
    }

    /// Every raw record that a producer enqueued, in enqueue order.
    pub(super) fn sent(&self) -> Vec<RawRecord> {
        let entries = self.log.entries.lock();
        entries.iter().map(|entry| entry.raw.clone()).collect()
    }

    /// The count of the aborts that ended.
    pub(super) fn aborts(&self) -> usize {
        self.log.aborts.load(Ordering::SeqCst)
    }

    /// Stops each abort until the guard drops.
    pub(super) async fn hold_aborts(&self) -> OwnedRwLockWriteGuard<()> {
        self.log.hold.clone().write_owned().await
    }

    /// Stops each commit before it applies, until the guard drops.
    pub(super) async fn hold_commits(&self) -> OwnedRwLockWriteGuard<()> {
        self.log.hold_commits.clone().write_owned().await
    }

    /// Stops each commit after it applies, until the guard drops. The caller
    /// of the commit then waits, though the records are visible.
    pub(super) async fn hold_returns(&self) -> OwnedRwLockWriteGuard<()> {
        self.log.hold_returns.clone().write_owned().await
    }

    /// Completes when an abort starts.
    pub(super) async fn aborting(&self) {
        self.log.aborting.notified().await;
    }

    /// Completes when a commit starts.
    pub(super) async fn committing(&self) {
        self.log.committing.notified().await;
    }

    /// Completes when a commit applied.
    pub(super) async fn applied(&self) {
        self.log.committed.notified().await;
    }

    /// The proofs that the broker answered.
    pub(super) fn proofs(&self) -> watch::Receiver<Proofs> {
        self.log.proofs.subscribe()
    }

    /// Whether this generation is no longer the current owner.
    fn dead(&self) -> bool {
        self.epoch < self.log.epoch.load(Ordering::SeqCst)
    }

    /// Appends `raw`, a record of an open transaction of `producer`. Returns
    /// its index and its offset.
    fn append(&self, producer: &Producer, raw: RawRecord) -> (usize, Offset) {
        let offset = {
            let mut next = self.log.next.lock();
            let next = &mut next[usize::try_from(raw.partition).unwrap_or_default() % PARTITIONS];
            *next += 1;
            *next - 1
        };
        let mut entries = self.log.entries.lock();
        entries.push(Entry {
            raw,
            offset,
            epoch: self.epoch,
            state: State::Open,
        });
        let index = entries.len() - 1;
        producer.open.lock().push(index);
        (index, offset)
    }

    /// The partition of `key` under the partitioner of this owner. Each owner
    /// has another partitioner.
    fn partition_of(&self, key: &str) -> Partition {
        let hash = usize::try_from(xxh3_64(key.as_bytes()) % PARTITIONS as u64).unwrap_or(0);
        Partition::try_from((hash + self.epoch) % PARTITIONS).unwrap_or(0)
    }

    /// The outcome of `decision` in the log now.
    fn outcome(&self, segment: SegmentKey, decision: &Decision) -> Result<Outcome, OutcomeError> {
        let entries = self.log.entries.lock();
        let stop = |reason, at| OutcomeError::Stopped {
            segment,
            batch: decision.batch(),
            reason,
            at,
        };
        let (mut committed, mut aborted, mut open) = (0_usize, Vec::new(), false);
        let mut first = None;
        let outputs: Vec<_> = decision
            .runs()
            .iter()
            .flat_map(|run| &run.outputs)
            .collect();
        for output in &outputs {
            let at = At {
                topic: output.destination.name,
                partition: output.partition,
                offset: output.offset,
            };
            first.get_or_insert(at);
            let Some(entry) = entries.iter().find(|entry| {
                (entry.raw.topic, entry.raw.partition, entry.offset)
                    == (at.topic, at.partition, at.offset)
            }) else {
                return Err(stop(Reason::Missing, at));
            };
            if fingerprint(&entry.raw) != Some(output.record) {
                return Err(stop(Reason::Mismatch, at));
            }
            match entry.state {
                State::Open => open = true,
                State::Committed => committed += 1,
                State::Aborted => aborted.push(entry.raw.clone()),
            }
        }
        match first {
            _ if open => Ok(Outcome::Unresolved),
            _ if aborted.len() == outputs.len() => Ok(Outcome::Aborted(aborted)),
            _ if committed == outputs.len() => Ok(Outcome::Committed),
            Some(at) => Err(stop(Reason::Mixed, at)),
            None => Ok(Outcome::Aborted(aborted)),
        }
    }
}

impl Producer {
    /// Ends the open transaction with `state`, unless the producer is dead.
    fn end(&self, state: State) -> Result<(), Failure> {
        if self.broker.dead() {
            return Err(Failure::Unknown(KafkaError::Canceled));
        }
        let log = &self.broker.log;
        let open = take(&mut *self.open.lock());
        {
            let mut entries = log.entries.lock();
            for &index in &open {
                if let Some(entry) = entries.get_mut(index) {
                    entry.state = state;
                }
            }
        }
        if state == State::Committed {
            log.visible.lock().extend(open);
        }
        log.changes.send_modify(|changes| *changes += 1);
        Ok(())
    }

    /// The future of the delivery of an entry at `offset` of `partition`.
    fn delivery(
        &self,
        partition: Partition,
        offset: Offset,
    ) -> impl Future<Output = Result<(Partition, Offset), SendError>> + Send + use<> {
        let delay = self.broker.log.delay;
        async move {
            sleep(delay).await;
            Ok((partition, offset))
        }
    }
}

impl Factory for Broker {
    type Member = Producer;

    fn create(&self, _n: usize) -> KafkaResult<Producer> {
        Ok(Producer {
            broker: self.clone(),
            open: Mutex::default(),
        })
    }

    fn source_system(&self) -> &str {
        &self.source
    }
}

impl Member for Producer {
    fn begin(&self) -> KafkaResult<()> {
        Ok(())
    }

    fn commit(&self) -> Result<(), Failure> {
        let log = &self.broker.log;
        log.commits.fetch_add(1, Ordering::SeqCst);
        log.committing.notify_one();
        drop(log.hold_commits.blocking_read());
        self.end(State::Committed)?;
        log.committed.notify_one();
        drop(log.hold_returns.blocking_read());
        Ok(())
    }

    fn abort(&self) -> Result<(), Failure> {
        let log = &self.broker.log;
        log.aborting.notify_one();
        drop(log.hold.blocking_read());
        self.end(State::Aborted)?;
        log.aborts.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    fn enqueue<'a>(
        &'a self,
        record: &'a Record,
        _span: &Span,
    ) -> Result<
        impl Future<Output = Result<(Partition, Offset), SendError>> + Send + 'a,
        EnqueueError<SendError>,
    > {
        if self.broker.dead() {
            return Err(EnqueueError::Failed(KafkaError::Canceled.into()));
        }
        let broker = &self.broker;
        let partition = broker.partition_of(&record.key);
        let raw = RawRecord {
            topic: record.topic,
            partition,
            key: Some(record.key.as_bytes().into()),
            payload: record.payload.clone(),
            headers: vec![
                (
                    SOURCE_SYSTEM_HEADER.into(),
                    Some(broker.source.as_bytes().into()),
                ),
                (
                    RECORD_ID_HEADER.into(),
                    Some(record.id.as_str().as_bytes().into()),
                ),
            ],
        };
        let (_, offset) = broker.append(self, raw);
        Ok(self.delivery(partition, offset))
    }

    fn resend<'a>(
        &'a self,
        record: &'a RawRecord,
        _span: &Span,
    ) -> Result<
        impl Future<Output = Result<(Partition, Offset), SendError>> + Send + 'a,
        EnqueueError<SendError>,
    > {
        if self.broker.dead() {
            return Err(EnqueueError::Failed(KafkaError::Canceled.into()));
        }
        let (_, offset) = self.broker.append(self, record.clone());
        Ok(self.delivery(record.partition, offset))
    }
}

impl Prove for Broker {
    /// Answers from the log now. A proof that finds an open transaction waits
    /// for the next change of a transaction state before it returns
    /// [`Outcome::Unresolved`], as a real proof waits for its reads.
    async fn prove(
        &self,
        segment: SegmentKey,
        decision: &Decision,
    ) -> Result<Outcome, OutcomeError> {
        let mut changes = self.log.changes.subscribe();
        let outcome = self.outcome(segment, decision);
        let unresolved = matches!(outcome, Ok(Outcome::Unresolved));
        self.log.proofs.send_modify(|proofs| {
            proofs.total += 1;
            proofs.unresolved += usize::from(unresolved);
        });
        if unresolved {
            // The sender lives in the log, so the wait ends at a change.
            drop(changes.changed().await);
        }
        outcome
    }
}

impl Ownership for Owner {
    fn owned(&self) -> bool {
        true
    }

    fn revoked(&self) -> impl Future<Output = ()> + Send {
        pending()
    }
}

/// The fingerprint of the `record-id` header of `raw`.
fn fingerprint(raw: &RawRecord) -> Option<RecordFingerprint> {
    let (_, value) = raw
        .headers
        .iter()
        .find(|(name, _)| &**name == RECORD_ID_HEADER)?;
    let text = from_utf8(value.as_deref()?).ok()?;
    Some(RecordFingerprint::from(&RecordId::from(text)))
}
