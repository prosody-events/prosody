//! Producers that measure their transactions, and the broker abort of the
//! workload.
//!
//! [`Timed`] wraps the Kafka factory of the client. Each producer that it
//! creates records the records and bytes that each transaction enqueued, how
//! long the transaction ran, and how it ended. [`Probe::abort_next`] makes the
//! next commit abort on the broker instead. The coordinator calls the commit
//! only after the decision and both promotions, so the abort follows the
//! decision.

use crate::batch::{EnqueueError, Record};
use crate::coordinator::DestinationError;
use crate::loader::RawRecord;
use crate::producer::transaction::{Factory, Failure, Member, SendError};
use crate::{Offset, Partition, Topic};
use parking_lot::Mutex;
use rdkafka::error::{KafkaError, KafkaResult};
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use tracing::Span;

/// A factory whose producers report to one [`Probe`].
pub(super) struct Timed<F> {
    factory: F,
    probe: Arc<Probe>,
}

/// A producer of [`Timed`].
pub(super) struct TimedMember<M> {
    member: M,
    probe: Arc<Probe>,
    source_system: Box<str>,
    /// Set after an injected abort, so the abort that the lease sends next
    /// succeeds without a second request to the broker.
    aborted: AtomicBool,
    /// The transaction that runs on this producer.
    open: Mutex<Option<Transaction>>,
}

/// What the producers of one [`Timed`] factory observed.
#[derive(Default)]
pub(super) struct Probe {
    /// The next commit aborts on the broker instead.
    abort_next: AtomicBool,
    /// The transactions that ended, in end order.
    ended: Mutex<Vec<Transaction>>,
}

/// One transaction of a producer.
#[derive(Clone, Copy, Debug)]
pub(super) struct Transaction {
    /// The records that the transaction enqueued.
    pub(super) records: usize,
    /// The measured bytes of those records, as the reservation counts them.
    pub(super) bytes: usize,
    /// When the transaction began.
    pub(super) begun: Instant,
    /// The time from the begin to the end of the commit or the abort.
    pub(super) duration: Duration,
    /// How the transaction ended.
    pub(super) end: End,
}

/// How a transaction ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum End {
    /// It has not ended.
    Open,
    /// Kafka committed it.
    Committed,
    /// The lease aborted it.
    Aborted,
    /// The broker aborted it in place of the commit.
    Injected,
    /// The commit failed, after the broker aborted the transaction.
    Failed,
}

impl<F> Timed<F> {
    /// Wraps `factory`, and reports to `probe`.
    pub(super) fn new(factory: F, probe: Arc<Probe>) -> Self {
        Self { factory, probe }
    }
}

impl Probe {
    /// Makes the next commit abort on the broker instead.
    pub(super) fn abort_next(&self) {
        self.abort_next.store(true, Ordering::SeqCst);
    }

    /// The transactions that ended, in end order.
    pub(super) fn ended(&self) -> Vec<Transaction> {
        self.ended.lock().clone()
    }
}

impl<M> TimedMember<M> {
    fn opened(&self) {
        *self.open.lock() = Some(Transaction {
            records: 0,
            bytes: 0,
            begun: Instant::now(),
            duration: Duration::ZERO,
            end: End::Open,
        });
    }

    fn enqueued(&self, bytes: usize) {
        if let Some(open) = &mut *self.open.lock() {
            open.records += 1;
            open.bytes += bytes;
        }
    }

    /// Records the end of the running transaction, if any.
    fn end(&self, end: End) {
        if let Some(mut open) = self.open.lock().take() {
            open.duration = open.begun.elapsed();
            open.end = end;
            self.probe.ended.lock().push(open);
        }
    }
}

impl<F: Factory> Factory for Timed<F> {
    type Member = TimedMember<F::Member>;

    fn create(&self, n: usize) -> KafkaResult<Self::Member> {
        Ok(TimedMember {
            member: self.factory.create(n)?,
            probe: self.probe.clone(),
            source_system: self.factory.source_system().into(),
            aborted: AtomicBool::new(false),
            open: Mutex::default(),
        })
    }

    fn source_system(&self) -> &str {
        self.factory.source_system()
    }

    fn verify(
        &self,
        topic: Topic,
        window: Duration,
    ) -> impl Future<Output = Result<(), DestinationError>> + Send {
        self.factory.verify(topic, window)
    }
}

impl<M: Member> Member for TimedMember<M> {
    fn begin(&self) -> KafkaResult<()> {
        self.member.begin()?;
        self.opened();
        Ok(())
    }

    /// Commits, or aborts on the broker when the probe asks for it. The
    /// injected abort returns an abortable failure, as a broker abort does.
    fn commit(&self) -> Result<(), Failure> {
        if self.probe.abort_next.swap(false, Ordering::SeqCst) {
            self.member.abort()?;
            self.aborted.store(true, Ordering::SeqCst);
            self.end(End::Injected);
            return Err(Failure::Abortable(KafkaError::Canceled));
        }
        let committed = self.member.commit();
        let end = if committed.is_ok() {
            End::Committed
        } else {
            End::Failed
        };
        self.end(end);
        committed
    }

    fn abort(&self) -> Result<(), Failure> {
        if self.aborted.swap(false, Ordering::SeqCst) {
            return Ok(());
        }
        self.member.abort()?;
        self.end(End::Aborted);
        Ok(())
    }

    fn enqueue<'a>(
        &'a self,
        record: &'a Record,
        span: &Span,
    ) -> Result<
        impl Future<Output = Result<(Partition, Offset), SendError>> + Send + 'a,
        EnqueueError<SendError>,
    > {
        self.enqueued(record.bytes(&self.source_system));
        self.member.enqueue(record, span)
    }

    fn resend<'a>(
        &'a self,
        record: &'a RawRecord,
        span: &Span,
    ) -> Result<
        impl Future<Output = Result<(Partition, Offset), SendError>> + Send + 'a,
        EnqueueError<SendError>,
    > {
        let length = |bytes: &Option<Box<[u8]>>| bytes.as_deref().map_or(0, <[u8]>::len);
        self.enqueued(length(&record.key) + length(&record.payload));
        self.member.resend(record, span)
    }
}
