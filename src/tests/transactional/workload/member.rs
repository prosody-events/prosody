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
use crate::producer::transaction::{Factory, Failure, Member, SendError};
use crate::{Offset, Partition};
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
}

/// What the producers of one [`Timed`] factory observed.
#[derive(Default)]
pub(super) struct Probe {
    /// The next commit aborts on the broker instead.
    abort_next: AtomicBool,
    state: Mutex<Observed>,
}

/// The transactions that ended, and the one that runs.
#[derive(Default)]
struct Observed {
    open: Option<Transaction>,
    ended: Vec<Transaction>,
}

/// One transaction of a producer.
#[derive(Clone, Copy, Debug)]
pub(super) struct Transaction {
    /// The records that the transaction enqueued.
    pub(super) records: usize,
    /// The measured bytes of those records, as the reservation counts them.
    pub(super) bytes: usize,
    /// When the transaction began.
    begun: Instant,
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
        self.state.lock().ended.clone()
    }

    fn begin(&self) {
        self.state.lock().open = Some(Transaction {
            records: 0,
            bytes: 0,
            begun: Instant::now(),
            duration: Duration::ZERO,
            end: End::Open,
        });
    }

    fn enqueued(&self, bytes: usize) {
        if let Some(open) = &mut self.state.lock().open {
            open.records += 1;
            open.bytes += bytes;
        }
    }

    fn end(&self, end: End) {
        let mut state = self.state.lock();
        if let Some(mut open) = state.open.take() {
            open.duration = open.begun.elapsed();
            open.end = end;
            state.ended.push(open);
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
        })
    }

    fn source_system(&self) -> &str {
        self.factory.source_system()
    }
}

impl<M: Member> Member for TimedMember<M> {
    fn begin(&self) -> KafkaResult<()> {
        self.member.begin()?;
        self.probe.begin();
        Ok(())
    }

    /// Commits, or aborts on the broker when the probe asks for it. The
    /// injected abort returns an abortable failure, as a broker abort does.
    fn commit(&self) -> Result<(), Failure> {
        if self.probe.abort_next.swap(false, Ordering::SeqCst) {
            self.member.abort()?;
            self.aborted.store(true, Ordering::SeqCst);
            self.probe.end(End::Injected);
            return Err(Failure::Abortable(KafkaError::Canceled));
        }
        self.member.commit()?;
        self.probe.end(End::Committed);
        Ok(())
    }

    fn abort(&self) -> Result<(), Failure> {
        if self.aborted.swap(false, Ordering::SeqCst) {
            return Ok(());
        }
        self.member.abort()?;
        self.probe.end(End::Aborted);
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
        self.probe.enqueued(record.bytes(&self.source_system));
        self.member.enqueue(record, span)
    }
}
