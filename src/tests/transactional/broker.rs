//! A model of the Kafka transactions of the publish test.
//!
//! Each producer holds the records of its open transaction. A commit makes
//! them visible to a `read_committed` reader, and an abort drops them. The
//! model counts each commit request, so a test sees a commit that comes too
//! early even before a reader could see its records. A test can hold each
//! abort, fail each commit, and revoke the source partition. [`coordinator`]
//! builds the coordinator of one source partition over the broker.

use crate::batch::{EnqueueError, Record};
use crate::coordinator::{Coordinator, Settings};
use crate::decision::limits::Limits;
use crate::decision::store::{DecisionStore, DecisionWriter, Pending};
use crate::decision::{Destination, SegmentKey, TopicId};
use crate::producer::transaction::{
    Factory, Failure, Member, Ownership, SendError, TransactionConfiguration, Transactions,
};
use crate::record::RecordId;
use crate::timers::datetime::CompactDateTime;
use crate::timers::duration::CompactDuration;
use crate::{Key, Offset, Partition, Topic};
use color_eyre::eyre::{Result, ensure};
use parking_lot::Mutex;
use rdkafka::error::{KafkaError, KafkaResult};
use std::future::Future;
use std::mem::take;
use std::num::NonZeroU16;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::futures::Notified;
use tokio::sync::{Notify, OwnedRwLockWriteGuard, RwLock, watch};
use tokio::time::sleep;
use tracing::Span;
use uuid::Uuid;

/// A record as a reader sees it: its topic, its key, and its payload.
pub(crate) type Seen = (Topic, Key, Option<Box<[u8]>>);

/// The broker of the test. Clones share it.
#[derive(Clone, Default)]
pub(crate) struct Broker(Arc<Log>);

#[derive(Default)]
struct Log {
    /// The source system of each record. The test leaves it empty.
    source_system: Box<str>,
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
    /// The transactions that ended with no record.
    empty: AtomicUsize,
    /// Each abort waits to read it. A test holds its write lock to stop
    /// them.
    hold: Arc<RwLock<()>>,
    /// Notified when a producer enqueues a record.
    enqueued: Notify,
    /// The records that a `read_committed` reader sees, with their
    /// identities, in commit order.
    visible: Mutex<Vec<(Seen, RecordId)>>,
    /// The next offset of the single partition.
    next: Mutex<Offset>,
}

/// A producer of the broker. It holds the records of its open transaction.
pub(crate) struct Producer {
    broker: Broker,
    open: Mutex<Vec<(Seen, RecordId)>>,
}

/// The owner of the source partition. Clones share it. It holds the
/// partition until a test revokes it.
#[derive(Clone, Default)]
pub(crate) struct Owner(Arc<watch::Sender<bool>>);

impl Broker {
    /// A broker that delivers each record `delay` after its enqueue.
    pub(crate) fn delayed(delay: Duration) -> Self {
        Self(Arc::new(Log {
            delay,
            ..Log::default()
        }))
    }

    /// The count of the transactions that began.
    pub(super) fn begins(&self) -> usize {
        self.0.begins.load(Ordering::SeqCst)
    }

    /// The count of the commit requests so far.
    pub(crate) fn commits(&self) -> usize {
        self.0.commits.load(Ordering::SeqCst)
    }

    /// Counts each later commit request as early, until
    /// [`Self::allow_commits`].
    pub(super) fn forbid_commits(&self) {
        self.0.forbidden.store(true, Ordering::SeqCst);
    }

    /// Ends [`Self::forbid_commits`].
    pub(super) fn allow_commits(&self) {
        self.0.forbidden.store(false, Ordering::SeqCst);
    }

    /// The count of the commit requests that arrived while commits were
    /// forbidden.
    pub(super) fn early_commits(&self) -> usize {
        self.0.early.load(Ordering::SeqCst)
    }

    /// Fails each later commit with an unknown outcome.
    pub(super) fn fail_commits(&self) {
        self.0.failing.store(true, Ordering::SeqCst);
    }

    /// The clock at the first enqueue, if any record arrived.
    pub(super) fn first_enqueue(&self) -> Option<CompactDateTime> {
        *self.0.first.lock()
    }

    /// The records that a `read_committed` reader sees.
    pub(super) fn visible(&self) -> Vec<Seen> {
        let visible = self.0.visible.lock();
        visible.iter().map(|(seen, _)| seen.clone()).collect()
    }

    /// The tag and the identity of each record that a `read_committed`
    /// reader sees, in commit order. The tag is the first payload byte.
    pub(crate) fn published(&self) -> Vec<(u8, RecordId)> {
        let visible = self.0.visible.lock();
        (visible.iter())
            .filter_map(|((_, _, payload), id)| Some((*payload.as_deref()?.first()?, id.clone())))
            .collect()
    }

    /// Completes when a producer enqueues a record after the first poll.
    pub(crate) fn enqueued(&self) -> Notified<'_> {
        self.0.enqueued.notified()
    }

    /// The count of the aborts that ended.
    pub(super) fn aborts(&self) -> usize {
        self.0.aborts.load(Ordering::SeqCst)
    }

    /// Stops each abort until the guard drops.
    pub(crate) async fn hold_aborts(&self) -> OwnedRwLockWriteGuard<()> {
        self.0.hold.clone().write_owned().await
    }

    /// Completes when an abort starts after the first poll.
    pub(crate) fn aborting(&self) -> Notified<'_> {
        self.0.aborting.notified()
    }

    /// The count of the transactions that ended with no record.
    pub(crate) fn empty(&self) -> usize {
        self.0.empty.load(Ordering::SeqCst)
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
        &self.0.source_system
    }
}

impl Member for Producer {
    fn begin(&self) -> KafkaResult<()> {
        self.broker.0.begins.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    fn commit(&self) -> Result<(), Failure> {
        let log = &self.broker.0;
        log.commits.fetch_add(1, Ordering::SeqCst);
        if log.forbidden.load(Ordering::SeqCst) {
            log.early.fetch_add(1, Ordering::SeqCst);
        }
        if log.failing.load(Ordering::SeqCst) {
            return Err(Failure::Unknown(KafkaError::Canceled));
        }
        let open = take(&mut *self.open.lock());
        if open.is_empty() {
            log.empty.fetch_add(1, Ordering::SeqCst);
        }
        log.visible.lock().extend(open);
        Ok(())
    }

    fn abort(&self) -> Result<(), Failure> {
        let log = &self.broker.0;
        log.aborting.notify_waiters();
        drop(log.hold.blocking_read());
        if take(&mut *self.open.lock()).is_empty() {
            log.empty.fetch_add(1, Ordering::SeqCst);
        }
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
        let seen = (record.topic, record.key.clone(), record.payload.clone());
        self.open.lock().push((seen, record.id.clone()));
        self.broker.0.enqueued.notify_waiters();
        let mut first = self.broker.0.first.lock();
        if first.is_none()
            && let Ok(now) = CompactDateTime::now()
        {
            *first = Some(now);
        }
        drop(first);
        let offset = {
            let mut next = self.broker.0.next.lock();
            *next += 1;
            *next - 1
        };
        let delay = self.broker.0.delay;
        Ok(async move {
            sleep(delay).await;
            Ok((0_i32, offset))
        })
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

/// The coordinator of the source partition of `segment` over `broker`, which
/// `owner` holds. It sends only to `topic` under `limits`, saves its
/// decisions in `decisions`, and gives recovery `window` seconds from the
/// first send. The segment row must be idle.
pub(crate) async fn coordinator<S: DecisionStore>(
    broker: &Broker,
    owner: Owner,
    decisions: S,
    segment: SegmentKey,
    topic: &str,
    window: u32,
    limits: Limits,
) -> Result<Coordinator<Broker, Owner, S>> {
    let config = TransactionConfiguration {
        max_concurrent_transactions: NonZeroU16::MIN,
        timeout: Duration::from_secs(10),
        capacity: limits.queue(),
    };
    let transactions = Arc::new(Transactions::new(broker.clone(), config)?);
    let destination = Destination {
        name: topic.into(),
        id: TopicId::from(Uuid::new_v4()),
    };
    let (writer, pending) = DecisionWriter::open(decisions, segment, limits).await?;
    ensure!(pending == Pending::Idle, "the segment row is not idle");
    let settings = Settings {
        destinations: Arc::from([destination]),
        version: Arc::from("v1"),
        window: CompactDuration::new(window),
        limits,
    };
    Ok(Coordinator::new(
        transactions,
        owner,
        writer,
        segment,
        settings,
    ))
}
