//! A model of the Kafka transactions of the publish test.
//!
//! Each producer holds the records of its open transaction. A commit makes
//! them visible to a `read_committed` reader, and an abort drops them. The
//! model counts each commit request, so a test sees a commit that comes too
//! early even before a reader could see its records. A test can hold each
//! abort, fail each commit, and revoke the source partition.

use crate::batch::{EnqueueError, Record};
use crate::producer::transaction::{Factory, Failure, Member, Ownership, SendError};
use crate::timers::datetime::CompactDateTime;
use crate::{Key, Offset, Partition, Topic};
use parking_lot::Mutex;
use rdkafka::error::{KafkaError, KafkaResult};
use std::future::Future;
use std::mem::take;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::{OwnedRwLockWriteGuard, RwLock, watch};
use tokio::time::sleep;
use tracing::Span;

/// A record as a reader sees it: its topic, its key, and its payload.
pub(super) type Seen = (Topic, Key, Option<Box<[u8]>>);

/// The broker of the test. Clones share it.
#[derive(Clone, Default)]
pub(super) struct Broker(Arc<Log>);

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
    /// Each abort waits to read it. A test holds its write lock to stop
    /// them.
    hold: Arc<RwLock<()>>,
    /// The records that a `read_committed` reader sees, in commit order.
    visible: Mutex<Vec<Seen>>,
    /// The next offset of the single partition.
    next: Mutex<Offset>,
}

/// A producer of the broker. It holds the records of its open transaction.
pub(super) struct Producer {
    broker: Broker,
    open: Mutex<Vec<Seen>>,
}

/// The owner of the source partition. Clones share it. It holds the
/// partition until a test revokes it.
#[derive(Clone, Default)]
pub(super) struct Owner(Arc<watch::Sender<bool>>);

impl Broker {
    /// A broker that delivers each record `delay` after its enqueue.
    pub(super) fn delayed(delay: Duration) -> Self {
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
    pub(super) fn commits(&self) -> usize {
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
        self.0.visible.lock().clone()
    }

    /// The count of the aborts that ended.
    pub(super) fn aborts(&self) -> usize {
        self.0.aborts.load(Ordering::SeqCst)
    }

    /// Stops each abort until the guard drops.
    pub(super) async fn hold_aborts(&self) -> OwnedRwLockWriteGuard<()> {
        self.0.hold.clone().write_owned().await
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
        log.visible.lock().extend(take(&mut *self.open.lock()));
        Ok(())
    }

    fn abort(&self) -> Result<(), Failure> {
        let log = &self.broker.0;
        drop(log.hold.blocking_read());
        self.open.lock().clear();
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
        self.open.lock().push(seen);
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
