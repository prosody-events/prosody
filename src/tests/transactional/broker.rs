//! A model of the Kafka transactions of the publish test.
//!
//! Each producer holds the records of its open transaction. A commit makes
//! them visible to a `read_committed` reader, and an abort drops them. The
//! model counts each commit request, so a test sees a commit that comes too
//! early even before a reader could see its records. A test can hold each
//! abort.

use crate::batch::{EnqueueError, Record};
use crate::producer::transaction::{Factory, Failure, Member, Ownership, SendError};
use crate::{Key, Offset, Partition, Topic};
use parking_lot::Mutex;
use rdkafka::error::KafkaResult;
use std::future::{Future, pending};
use std::mem::take;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::{Notify, OwnedRwLockWriteGuard, RwLock};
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
    /// The commit requests that reached the broker.
    commits: AtomicUsize,
    /// The aborts that ended.
    aborts: AtomicUsize,
    /// Each abort waits to read it. A test holds its write lock to stop
    /// them.
    hold: Arc<RwLock<()>>,
    /// Notified when an abort starts.
    aborting: Notify,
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

/// The owner of the source partition. It never loses the partition.
#[derive(Clone, Copy)]
pub(super) struct Owner;

impl Broker {
    /// A broker that delivers each record `delay` after its enqueue.
    pub(super) fn delayed(delay: Duration) -> Self {
        Self(Arc::new(Log {
            delay,
            ..Log::default()
        }))
    }

    /// The count of the commit requests so far.
    pub(super) fn commits(&self) -> usize {
        self.0.commits.load(Ordering::SeqCst)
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

    /// Completes when an abort starts.
    pub(super) async fn aborting(&self) {
        self.0.aborting.notified().await;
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
        Ok(())
    }

    fn commit(&self) -> Result<(), Failure> {
        let log = &self.broker.0;
        log.commits.fetch_add(1, Ordering::SeqCst);
        log.visible.lock().extend(take(&mut *self.open.lock()));
        Ok(())
    }

    fn abort(&self) -> Result<(), Failure> {
        let log = &self.broker.0;
        log.aborting.notify_one();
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

impl Ownership for Owner {
    fn owned(&self) -> bool {
        true
    }

    fn revoked(&self) -> impl Future<Output = ()> + Send {
        pending()
    }
}
