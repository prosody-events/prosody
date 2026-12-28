//! Tests of the transactional pool and its leases.
//!
//! The in-memory tests use a scripted member. The broker tests use the Kafka
//! broker of `docker-compose.yaml`.

use super::{
    Coordinates, Factory, Failure, Member, Ownership, SendError, TransactionConfiguration,
    Transactions,
};
use crate::batch::{EnqueueError, Record};
use crate::decision::limits::{Budget, CLIENT};
use crate::error::Release;
use crate::loader::RawRecord;
use crate::record::RecordId;
use crate::test_util::captured_spans;
use crate::{Offset, Partition, Topic};
use opentelemetry::baggage::{Baggage, BaggageExt};
use opentelemetry::trace::{SpanContext, SpanId, TraceContextExt, TraceFlags, TraceId, TraceState};
use opentelemetry::{Context, KeyValue};
use parking_lot::Mutex;
use rdkafka::error::{KafkaError, KafkaResult, RDKafkaErrorCode};
use std::collections::VecDeque;
use std::future::{Future, Ready};
use std::num::NonZeroU16;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread::{self, ThreadId};
use std::time::Duration;
use tokio::sync::{Notify, RwLock};
use tokio::time::{Instant, sleep_until};
use tokio_util::sync::CancellationToken;
use tracing::Span;

mod broker;
mod ends;
mod idle;
mod large;
mod measure;
mod order;
mod outage;
mod pool;
mod stop;

/// The partitions of the scripted topic.
const PARTITIONS: usize = 3;

/// The source system of the scripted members.
const SOURCE: &str = "scripted";

/// The shared script and log of the scripted members of one pool.
#[derive(Default)]
struct Script {
    /// The number of members that the factory created.
    created: AtomicUsize,
    /// Each creation waits to read it. A test holds its write lock to stop
    /// them.
    init: RwLock<()>,
    /// The next creation fails.
    fail_create: AtomicBool,
    /// Each begin waits to read it. A test holds its write lock to stop
    /// them.
    begins: RwLock<()>,
    /// The next begin fails.
    fail_begin: AtomicBool,
    /// The failures of the next commits and aborts, in order. Each end
    /// succeeds when the queue is empty.
    failures: Mutex<VecDeque<Scripted>>,
    /// Each commit and abort waits to read it. A test holds its write lock
    /// to stop them.
    hold: RwLock<()>,
    /// Notified when a commit or an abort starts.
    ending: Notify,
    /// Each member waits to read it when it drops. A test holds its write
    /// lock to stop the close.
    close: RwLock<()>,
    /// Notified when a member starts to close.
    closing: Notify,
    /// The thread that runs the current-thread runtime of the test.
    worker: Worker,
    /// The number of members that closed on [`Script::worker`].
    worker_closes: AtomicUsize,
    /// Each call, with the number of its member.
    calls: Mutex<Vec<(usize, Call)>>,
    /// The delay of each delivery, by the sequence of its enqueue.
    delays: Vec<Duration>,
    /// The sequence of the enqueue that the full queue refuses.
    refuse: Option<usize>,
}

/// The thread that created the script. Each test creates its script on the
/// thread of its current-thread runtime.
struct Worker(ThreadId);

/// A scripted failure of a commit or an abort.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Scripted {
    Retriable,
    Abortable,
    Unknown,
}

/// A call to a scripted member.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Call {
    Begin,
    Commit,
    Abort,
}

/// Creates scripted members.
struct Scripts(Arc<Script>);

/// A member that follows its script. It delivers record `n` of a send at the
/// delay of `n` after its enqueue, at the next offset of the partition of its
/// key.
struct ScriptedMember {
    n: usize,
    script: Arc<Script>,
    enqueued: AtomicUsize,
    offsets: Mutex<[Offset; PARTITIONS]>,
}

/// The ownership of a test partition.
#[derive(Clone, Default)]
struct Owner {
    lost: Arc<AtomicBool>,
    revoked: CancellationToken,
}

impl Script {
    fn with_delays(delays: Vec<Duration>) -> Self {
        Self {
            delays,
            ..Self::default()
        }
    }

    /// The calls of member `n`.
    fn calls_of(&self, n: usize) -> Vec<Call> {
        let calls = self.calls.lock();
        calls
            .iter()
            .filter(|(member, _)| *member == n)
            .map(|(_, call)| *call)
            .collect()
    }

    fn created(&self) -> usize {
        self.created.load(Ordering::SeqCst)
    }
}

impl Default for Worker {
    fn default() -> Self {
        Self(thread::current().id())
    }
}

impl Factory for Scripts {
    type Member = ScriptedMember;

    fn create(&self, n: usize, _stop: &CancellationToken) -> KafkaResult<ScriptedMember> {
        self.0.created.fetch_add(1, Ordering::SeqCst);
        drop(self.0.init.blocking_read());
        if self.0.fail_create.swap(false, Ordering::SeqCst) {
            return Err(KafkaError::ClientCreation("scripted".to_owned()));
        }
        Ok(ScriptedMember {
            n,
            script: self.0.clone(),
            enqueued: AtomicUsize::new(0),
            offsets: Mutex::new([0; PARTITIONS]),
        })
    }

    fn source_system(&self) -> &'static str {
        SOURCE
    }
}

impl ScriptedMember {
    /// Logs `call`, and returns the next scripted result.
    fn end(&self, call: Call) -> Result<(), Failure> {
        self.script.calls.lock().push((self.n, call));
        self.script.ending.notify_one();
        drop(self.script.hold.blocking_read());
        match self.script.failures.lock().pop_front() {
            None => Ok(()),
            Some(Scripted::Retriable) => Err(Failure::Retriable(KafkaError::Canceled)),
            Some(Scripted::Abortable) => Err(Failure::Abortable(KafkaError::Canceled)),
            Some(Scripted::Unknown) => Err(Failure::Unknown(KafkaError::Canceled)),
        }
    }
}

impl Drop for ScriptedMember {
    /// A close on the runtime thread never waits, and the script counts it.
    fn drop(&mut self) {
        self.script.closing.notify_one();
        if thread::current().id() == self.script.worker.0 {
            self.script.worker_closes.fetch_add(1, Ordering::SeqCst);
            return;
        }
        drop(self.script.close.blocking_read());
    }
}

impl Member for ScriptedMember {
    fn begin(&self) -> KafkaResult<()> {
        drop(self.script.begins.blocking_read());
        self.script.calls.lock().push((self.n, Call::Begin));
        if self.script.fail_begin.swap(false, Ordering::SeqCst) {
            return Err(KafkaError::MessageProduction(RDKafkaErrorCode::Fail));
        }
        Ok(())
    }

    fn commit(&self, _wait: Duration) -> Result<(), Failure> {
        self.end(Call::Commit)
    }

    fn abort(&self, _wait: Duration) -> Result<(), Failure> {
        self.end(Call::Abort)
    }

    fn enqueue<'a>(
        &'a self,
        record: &'a Record,
        _span: &Span,
    ) -> Result<
        impl Future<Output = Result<(Partition, Offset), SendError>> + Send + 'a,
        EnqueueError<SendError>,
    > {
        let sequence = self.enqueued.fetch_add(1, Ordering::SeqCst);
        if self.script.refuse == Some(sequence) {
            let full = KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull);
            return Err(EnqueueError::Full(full.into()));
        }
        let delay = self
            .script
            .delays
            .get(sequence % self.script.delays.len().max(1))
            .copied()
            .unwrap_or_default();
        let partition = partition_of(&record.key);
        let offset = {
            let mut offsets = self.offsets.lock();
            let offset = offsets[partition];
            offsets[partition] += 1;
            offset
        };
        // The delay starts at the enqueue, as a broker delivery does.
        let delivered = Instant::now() + delay;
        Ok(async move {
            sleep_until(delivered).await;
            Ok((partition as Partition, offset))
        })
    }

    /// The pool tests never send a raw record.
    fn resend<'a>(
        &'a self,
        _record: &'a RawRecord,
        _span: &Span,
    ) -> Result<
        impl Future<Output = Result<(Partition, Offset), SendError>> + Send + 'a,
        EnqueueError<SendError>,
    > {
        Err::<Ready<_>, _>(EnqueueError::Failed(KafkaError::Canceled.into()))
    }
}

impl Ownership for Owner {
    fn owned(&self) -> bool {
        !self.lost.load(Ordering::SeqCst)
    }

    fn revoked(&self) -> impl Future<Output = ()> + Send {
        self.revoked.clone().cancelled_owned()
    }

    fn released(&self) -> Option<Release> {
        None
    }

    fn relinquish(&self) -> bool {
        self.revoked.cancel();
        !self.lost.swap(true, Ordering::SeqCst)
    }

    fn track<W: Future + Send>(&self, write: W) -> impl Future<Output = W::Output> + Send + use<W> {
        write
    }
}

/// The partition of `key`: its length modulo [`PARTITIONS`].
fn partition_of(key: &str) -> usize {
    key.len() % PARTITIONS
}

/// Whether each of `placed` is the place of its record in `records`. The
/// partition of a record follows its key, and its offset is the count of
/// earlier records of that partition in call order.
fn in_call_order(records: &[Record], placed: &[Coordinates]) -> bool {
    let mut next = [0 as Offset; PARTITIONS];
    records.len() == placed.len()
        && records.iter().zip(placed).all(|(record, placed)| {
            let partition = partition_of(&record.key);
            let offset = next[partition];
            next[partition] += 1;
            placed.topic() == record.topic
                && placed.partition() == partition as i32
                && placed.offset() == offset
        })
}

/// The settings of a test pool of `size` producers.
fn config(size: u16, capacity: Budget) -> TransactionConfiguration {
    TransactionConfiguration {
        max_concurrent_transactions: NonZeroU16::new(size).unwrap_or(NonZeroU16::MIN),
        timeout: Duration::from_secs(10),
        capacity,
    }
}

/// A pool of `size` scripted members.
fn pool(size: u16, script: &Arc<Script>) -> color_eyre::Result<Transactions<Scripts>> {
    Ok(Transactions::new(
        Scripts(script.clone()),
        config(size, CLIENT),
    )?)
}

/// A trace context with a sampled remote parent, the trace state
/// `vendor=v{state}`, and one baggage entry for each of `baggage`.
fn remote_context(state: u8, baggage: &[String]) -> color_eyre::Result<Context> {
    let parent = SpanContext::new(
        TraceId::from(0x0123_4567_89ab_cdef_0123_4567_89ab_cdef_u128),
        SpanId::from(0x1122_3344_5566_7788_u64),
        TraceFlags::SAMPLED,
        true,
        TraceState::from_key_value([("vendor", format!("v{state}"))])?,
    );
    let baggage = baggage
        .iter()
        .enumerate()
        .map(|(n, value)| KeyValue::new(format!("k{n}"), value.clone()))
        .collect::<Baggage>();
    Ok(Context::new()
        .with_remote_span_context(parent)
        .with_baggage(baggage))
}

/// Runs `f` under a subscriber with an `OpenTelemetry` layer, so each span
/// has a valid trace context.
fn traced(f: impl FnOnce() -> color_eyre::Result<()>) -> color_eyre::Result<()> {
    let mut outcome = Ok(());
    captured_spans(|| outcome = f());
    outcome
}

/// A record of `key` on `topic`, with a payload of `size` bytes, or an excise.
fn record(topic: Topic, key: &str, size: Option<usize>) -> Record {
    let payload = size.map(|size| vec![0_u8; size].into_boxed_slice());
    Record::new(topic, key, payload, RecordId::fresh())
}
