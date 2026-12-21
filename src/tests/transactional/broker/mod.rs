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
//! outcome reader does from the brokers, and [`coordinator`] builds the
//! coordinator of one source partition over it. A test can also fail each
//! commit, forbid commits for a while, and revoke the source partition.

mod coordinator;
mod prove;

pub(crate) use coordinator::coordinator;

use crate::batch::{EnqueueError, Record};
use crate::loader::RawRecord;
use crate::producer::transaction::{Factory, Failure, Member, Ownership, SendError};
use crate::record::{RECORD_ID_HEADER, RecordId};
use crate::timers::datetime::CompactDateTime;
use crate::{Key, Offset, Partition, SOURCE_SYSTEM_HEADER, Topic};
use parking_lot::Mutex;
use rdkafka::error::{KafkaError, KafkaResult};
use std::future::Future;
use std::mem::take;
use std::str::from_utf8;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::futures::Notified;
use tokio::sync::{Notify, OwnedRwLockWriteGuard, RwLock, Semaphore, watch};
use tokio::time::sleep;
use tracing::Span;
use xxhash_rust::xxh3::xxh3_64;

/// The partitions of each topic.
const PARTITIONS: usize = 3;

/// The concurrent proofs of the broker.
const PROOFS: usize = 8;

/// A record as a reader sees it: its topic, its key, and its payload.
pub(crate) type Seen = (Topic, Key, Option<Box<[u8]>>);

/// The broker of the test, as one owner sees it. Clones share the log.
#[derive(Clone)]
pub(crate) struct Broker {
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
    /// The transactions that began.
    begins: AtomicUsize,
    /// The commit requests that reached the broker.
    commits: AtomicUsize,
    /// While set, each commit request counts as early.
    forbidden: AtomicBool,
    /// The commit requests that arrived while commits were forbidden.
    early: AtomicUsize,
    /// While set, each commit fails with an unknown outcome.
    failing: AtomicBool,
    /// The clock at the first enqueue.
    first: Mutex<Option<CompactDateTime>>,
    /// The aborts that ended.
    aborts: AtomicUsize,
    /// Notified when an abort starts.
    aborting: Notify,
    /// Notified when a producer enqueues a record.
    enqueued: Notify,
    /// The transactions that ended with no record.
    empty: AtomicUsize,
    /// Each abort waits to read it. A test holds its write lock to stop
    /// them.
    hold: Arc<RwLock<()>>,
    /// Each commit waits to read it before it applies. A test holds its
    /// write lock to stop them.
    hold_commits: Arc<RwLock<()>>,
    /// Each commit waits to read it after it applies, before it returns.
    hold_returns: Arc<RwLock<()>>,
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
    /// The permits of concurrent proofs. A replay keeps one until it drops.
    permits: Permits,
}

/// The permits of concurrent proofs, as many as a real outcome reader has.
struct Permits(Arc<Semaphore>);

impl Default for Permits {
    fn default() -> Self {
        Self(Arc::new(Semaphore::new(PROOFS)))
    }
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
pub(crate) struct Producer {
    broker: Broker,
    open: Mutex<Vec<usize>>,
}

/// The owner of the source partition. Clones share it. It holds the
/// partition until a test revokes it.
#[derive(Clone, Default)]
pub(crate) struct Owner(Arc<watch::Sender<bool>>);

impl Default for Broker {
    fn default() -> Self {
        Self::delayed(Duration::ZERO)
    }
}

impl Broker {
    /// A broker that delivers each record `delay` after its enqueue.
    pub(crate) fn delayed(delay: Duration) -> Self {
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

    /// The proof permits that replays hold now.
    pub(super) fn replays(&self) -> usize {
        PROOFS - self.log.permits.0.available_permits()
    }

    /// The count of the transactions that began.
    pub(super) fn begins(&self) -> usize {
        self.log.begins.load(Ordering::SeqCst)
    }

    /// The count of the commit requests so far.
    pub(crate) fn commits(&self) -> usize {
        self.log.commits.load(Ordering::SeqCst)
    }

    /// Counts each later commit request as early, until
    /// [`Self::allow_commits`].
    pub(super) fn forbid_commits(&self) {
        self.log.forbidden.store(true, Ordering::SeqCst);
    }

    /// Ends [`Self::forbid_commits`].
    pub(super) fn allow_commits(&self) {
        self.log.forbidden.store(false, Ordering::SeqCst);
    }

    /// The count of the commit requests that arrived while commits were
    /// forbidden.
    pub(super) fn early_commits(&self) -> usize {
        self.log.early.load(Ordering::SeqCst)
    }

    /// Fails each later commit with an unknown outcome.
    pub(super) fn fail_commits(&self) {
        self.log.failing.store(true, Ordering::SeqCst);
    }

    /// The clock at the first enqueue, if any record arrived.
    pub(super) fn first_enqueue(&self) -> Option<CompactDateTime> {
        *self.log.first.lock()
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

    /// The tag and the identity of each record that a `read_committed`
    /// reader sees, in commit order. The tag is the first payload byte.
    pub(crate) fn published(&self) -> Vec<(u8, RecordId)> {
        let committed = self.committed();
        (committed.iter())
            .filter_map(|raw| {
                let tag = *raw.payload.as_deref()?.first()?;
                let (_, id) = (raw.headers.iter()).find(|(name, _)| &**name == RECORD_ID_HEADER)?;
                let id = from_utf8(id.as_deref()?).ok()?;
                Some((tag, RecordId::from(id)))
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
    pub(crate) async fn hold_aborts(&self) -> OwnedRwLockWriteGuard<()> {
        self.log.hold.clone().write_owned().await
    }

    /// Completes when an abort starts after the first poll.
    pub(crate) fn aborting(&self) -> Notified<'_> {
        self.log.aborting.notified()
    }

    /// Completes when a producer enqueues a record after the first poll.
    pub(crate) fn enqueued(&self) -> Notified<'_> {
        self.log.enqueued.notified()
    }

    /// The count of the transactions that ended with no record.
    pub(crate) fn empty(&self) -> usize {
        self.log.empty.load(Ordering::SeqCst)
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
}

impl Producer {
    /// Ends the open transaction with `state`, unless the producer is dead.
    fn end(&self, state: State) -> Result<(), Failure> {
        if self.broker.dead() {
            return Err(Failure::Unknown(KafkaError::Canceled));
        }
        let log = &self.broker.log;
        let open = take(&mut *self.open.lock());
        if open.is_empty() {
            log.empty.fetch_add(1, Ordering::SeqCst);
        }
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
        self.broker.log.begins.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    fn commit(&self) -> Result<(), Failure> {
        let log = &self.broker.log;
        log.commits.fetch_add(1, Ordering::SeqCst);
        if log.forbidden.load(Ordering::SeqCst) {
            log.early.fetch_add(1, Ordering::SeqCst);
        }
        log.committing.notify_one();
        if log.failing.load(Ordering::SeqCst) {
            return Err(Failure::Unknown(KafkaError::Canceled));
        }
        drop(log.hold_commits.blocking_read());
        self.end(State::Committed)?;
        log.committed.notify_one();
        drop(log.hold_returns.blocking_read());
        Ok(())
    }

    fn abort(&self) -> Result<(), Failure> {
        let log = &self.broker.log;
        log.aborting.notify_waiters();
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
        let mut first = broker.log.first.lock();
        if first.is_none()
            && let Ok(now) = CompactDateTime::now()
        {
            *first = Some(now);
        }
        drop(first);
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
        broker.log.enqueued.notify_waiters();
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

impl Owner {
    /// Revokes the partition.
    pub(super) fn revoke(&self) {
        self.0.send_replace(true);
    }
}

impl Ownership for Owner {
    fn owned(&self) -> bool {
        !*self.0.borrow()
    }

    fn revoked(&self) -> impl Future<Output = ()> + Send {
        let mut revoked = self.0.subscribe();
        async move {
            // The wait also ends when every owner dropped.
            let _ = revoked.wait_for(|revoked| *revoked).await;
        }
    }
}
