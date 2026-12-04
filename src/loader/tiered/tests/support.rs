//! Test tiers, an oracle backstop, and the record generator for the tiered
//! loader properties.

use super::super::{Backstop, Coordinates, RecordTier};
use crate::cassandra::encoding::CASSANDRA_COMPRESSION_BLOCK_BYTES;
use crate::codec::{JsonCodec, JsonCodecError};
use crate::consumer::decode::DecodedRecord;
use crate::consumer::message::{ConsumerMessageValue, ConsumerRecord};
use crate::consumer::middleware::tests::test_support::TestError;
use crate::error::{ClassifyError, ErrorCategory};
use crate::loader::cassandra::CassandraTierError;
use crate::loader::cassandra::row::MessageRow;
use crate::peer::response::RequestId;
use crate::peer::response::headers::{RequestDeadline, RequestHeaders, ResultRequest};
use crate::peer::router::PeerId;
use crate::propagator::new_propagator;
use crate::subsystem::SubsystemName;
use crate::test_util::ArbJson;
use crate::{Offset, Topic};
use chrono::DateTime;
use opentelemetry::Context;
use opentelemetry::propagation::TextMapCompositePropagator;
use opentelemetry::trace::{
    SpanContext, SpanId, TraceContextExt as _, TraceFlags, TraceId, TraceState,
};
use quickcheck::{Arbitrary, Gen};
use serde_json::Value;
use std::error::Error as StdError;
use std::future::{Future, ready};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use thiserror::Error;
use tokio::sync::OwnedSemaphorePermit;
use tokio::task::yield_now;

/// The subsystem the loader under test answers for. Generated requests await
/// it, another subsystem, or both.
pub(crate) const RESPONDER: &str = "billing";

/// A tier that holds nothing. The Kafka loader tests use it to reach Kafka.
#[derive(Clone, Copy, Debug)]
pub(crate) struct NoTier;

impl<P: Send + Sync + 'static> RecordTier<P> for NoTier {
    type Error = TestError;

    const NAME: &'static str = "none";

    fn get(
        &self,
        _coordinates: Coordinates,
    ) -> impl Future<Output = Result<Option<DecodedRecord<P>>, TestError>> + Send {
        ready(Ok(None))
    }

    fn put(
        &self,
        _record: &DecodedRecord<P>,
    ) -> impl Future<Output = Result<bool, TestError>> + Send {
        ready(Ok(false))
    }
}

/// An in-memory durable tier. It stores each record as the Cassandra tier's
/// row, so it runs the same row encoding.
#[derive(Clone)]
pub(crate) struct MemoryTier {
    rows: Arc<scc::HashMap<Coordinates, MessageRow>>,
    propagator: Arc<TextMapCompositePropagator>,
}

impl MemoryTier {
    pub(crate) fn new() -> Self {
        Self {
            rows: Arc::default(),
            propagator: Arc::new(new_propagator()),
        }
    }
}

impl RecordTier<Value> for MemoryTier {
    type Error = CassandraTierError<JsonCodecError>;

    const NAME: &'static str = "memory-test";

    async fn get(
        &self,
        coordinates: Coordinates,
    ) -> Result<Option<DecodedRecord<Value>>, Self::Error> {
        let Some(row) = self
            .rows
            .read_async(&coordinates, |_, row| row.clone())
            .await
        else {
            return Ok(None);
        };
        Ok(Some(
            row.decode::<JsonCodec>(coordinates, &self.propagator)?,
        ))
    }

    async fn put(&self, record: &DecodedRecord<Value>) -> Result<bool, Self::Error> {
        let Some(row) = MessageRow::encode::<JsonCodec>(record, &self.propagator)? else {
            return Ok(false);
        };
        let meta = record.meta();
        self.rows
            .upsert_async((meta.topic, meta.partition, meta.offset), row)
            .await;
        Ok(true)
    }
}

/// A backstop that serves fixed records, counts its fetches, and fails on a
/// switch.
#[derive(Clone)]
pub(crate) struct OracleBackstop {
    records: Arc<Vec<DecodedRecord<Value>>>,
    pub(crate) fetches: Arc<AtomicUsize>,
    pub(crate) fails: Arc<AtomicBool>,
}

impl OracleBackstop {
    /// Serves `records`, where the record at offset `n` is `records[n]`.
    pub(crate) fn new(records: Vec<DecodedRecord<Value>>) -> Self {
        Self {
            records: Arc::new(records),
            fetches: Arc::default(),
            fails: Arc::default(),
        }
    }
}

impl Backstop for OracleBackstop {
    type Error = TestError;
    type Payload = Value;

    const NAME: &'static str = "oracle";

    async fn fetch(
        &self,
        (_, _, offset): Coordinates,
        permit: OwnedSemaphorePermit,
    ) -> Result<(DecodedRecord<Value>, OwnedSemaphorePermit), TestError> {
        self.fetches.fetch_add(1, Ordering::Relaxed);
        // A concurrent load of the same record runs while this fetch waits.
        yield_now().await;
        let record = if self.fails.load(Ordering::Relaxed) {
            Err(TestError(ErrorCategory::Transient))
        } else {
            usize::try_from(offset)
                .ok()
                .and_then(|index| self.records.get(index))
                .cloned()
                .ok_or(TestError(ErrorCategory::Permanent))
        };
        record.map(|record| (record, permit))
    }
}

/// A tier whose reads and writes fail while a switch is on. It counts the
/// reads that the loader tries.
#[derive(Clone)]
pub(crate) struct Faulty<T> {
    pub(crate) tier: T,
    pub(crate) read: Arc<AtomicBool>,
    pub(crate) write: Arc<AtomicBool>,
    pub(crate) reads: Arc<AtomicUsize>,
}

impl<T> Faulty<T> {
    pub(crate) fn new(tier: T) -> Self {
        Self {
            tier,
            read: Arc::default(),
            write: Arc::default(),
            reads: Arc::default(),
        }
    }
}

impl<T: RecordTier<Value>> RecordTier<Value> for Faulty<T> {
    type Error = Faulted<T::Error>;

    const NAME: &'static str = T::NAME;

    async fn get(
        &self,
        coordinates: Coordinates,
    ) -> Result<Option<DecodedRecord<Value>>, Self::Error> {
        self.reads.fetch_add(1, Ordering::Relaxed);
        if self.read.load(Ordering::Relaxed) {
            return Err(Faulted::Fault);
        }
        self.tier.get(coordinates).await.map_err(Faulted::Tier)
    }

    async fn put(&self, record: &DecodedRecord<Value>) -> Result<bool, Self::Error> {
        if self.write.load(Ordering::Relaxed) {
            return Err(Faulted::Fault);
        }
        self.tier.put(record).await.map_err(Faulted::Tier)
    }
}

/// One generated record. The pool of a trace places record `n` at offset `n`
/// of one topic and partition.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct ArbRecord {
    excise: bool,
    key: u8,
    millis: i64,
    source_system: Option<u8>,
    payload: ArbJson,
    request: Option<(u128, u128, u64, Vec<bool>)>,
    trace: Option<(u128, u64)>,
}

impl ArbRecord {
    /// Builds the record at `offset` of `topic`, partition 0.
    pub(crate) fn decoded(&self, topic: Topic, offset: Offset) -> DecodedRecord<Value> {
        if self.excise {
            DecodedRecord::Excise(Arc::new(self.value(topic, offset, ())))
        } else {
            DecodedRecord::Message(Arc::new(self.value(topic, offset, self.payload.0.clone())))
        }
    }

    fn value<P>(&self, topic: Topic, offset: Offset, payload: P) -> ConsumerMessageValue<P> {
        ConsumerMessageValue {
            source_system: self
                .source_system
                .map(|system| format!("system-{system}").as_str().into()),
            topic,
            partition: 0,
            offset,
            key: Arc::from(format!("key-{}", self.key)),
            timestamp: DateTime::from_timestamp_millis(self.millis).unwrap_or_default(),
            payload,
            request: self
                .request
                .as_ref()
                .and_then(|(id, peer, deadline, awaited)| {
                    let names = awaited.iter().map(|ours| {
                        SubsystemName::try_new(if *ours { RESPONDER } else { "ledger" })
                    });
                    RequestHeaders::new(
                        ResultRequest::new(
                            RequestId::from_bytes(id.to_be_bytes()),
                            PeerId::from_bytes(peer.to_be_bytes()),
                            RequestDeadline::from_unix_micros(*deadline),
                        ),
                        names.collect::<Result<_, _>>().ok()?,
                    )
                }),
            parent_context: self.trace.map_or_else(Context::new, |(trace, span)| {
                Context::new().with_remote_span_context(SpanContext::new(
                    TraceId::from_bytes(trace.max(1).to_be_bytes()),
                    SpanId::from_bytes(span.max(1).to_be_bytes()),
                    TraceFlags::SAMPLED,
                    true,
                    TraceState::NONE,
                ))
            }),
        }
    }
}

impl Arbitrary for ArbRecord {
    fn arbitrary(g: &mut Gen) -> Self {
        let awaited = (0..*g.choose(&[1_usize, 2]).unwrap_or(&1))
            .map(|_| bool::arbitrary(g))
            .collect();
        Self {
            excise: u8::arbitrary(g) % 5 == 0,
            key: u8::arbitrary(g) % 4,
            // Kafka and Cassandra both keep millisecond timestamps.
            millis: i64::from(u32::arbitrary(g)) * 1_000 + i64::from(u16::arbitrary(g) % 1_000),
            source_system: Option::arbitrary(g),
            payload: if u8::arbitrary(g) % 8 == 0 {
                large_json(g)
            } else {
                ArbJson::arbitrary(g)
            },
            request: bool::arbitrary(g).then(|| {
                (
                    u128::arbitrary(g),
                    u128::arbitrary(g),
                    u64::arbitrary(g),
                    awaited,
                )
            }),
            trace: Option::arbitrary(g),
        }
    }

    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        let simplest = Self {
            excise: false,
            key: 0,
            millis: 0,
            source_system: None,
            payload: ArbJson(Value::Null),
            request: None,
            trace: None,
        };
        let this = self.clone();
        Box::new(
            [
                Self {
                    request: None,
                    ..this.clone()
                },
                Self {
                    trace: None,
                    ..this.clone()
                },
                Self {
                    payload: ArbJson(Value::Null),
                    ..this.clone()
                },
                Self {
                    excise: false,
                    ..this.clone()
                },
                simplest,
            ]
            .into_iter()
            .filter(move |candidate| *candidate != this),
        )
    }
}

/// A JSON string longer than Cassandra's compression block, so its row takes
/// the Zstd encoding.
fn large_json(g: &mut Gen) -> ArbJson {
    let len = CASSANDRA_COMPRESSION_BLOCK_BYTES + usize::arbitrary(g) % 1_024;
    ArbJson(Value::String(
        (0..len).map(|_| char::arbitrary(g)).collect(),
    ))
}

/// Reports whether a loaded record is the oracle record, field by field, with
/// the request that `responder` answers. The trace context compares by its
/// span context, which is all a row keeps.
pub(crate) fn same(
    loaded: &ConsumerRecord<Value>,
    oracle: &DecodedRecord<Value>,
    responder: Option<&SubsystemName>,
) -> bool {
    fn fields<P: PartialEq>(a: &ConsumerMessageValue<P>, b: &ConsumerMessageValue<P>) -> bool {
        a.source_system == b.source_system
            && (a.topic, a.partition, a.offset) == (b.topic, b.partition, b.offset)
            && a.key == b.key
            && a.timestamp == b.timestamp
            && a.payload == b.payload
            && a.request == b.request
            && a.parent_context.span().span_context() == b.parent_context.span().span_context()
    }
    let derived = |value: Option<&RequestHeaders>| {
        value
            .zip(responder)
            .and_then(|(request, name)| request.addressed_to(name))
    };
    match (loaded, oracle) {
        (ConsumerRecord::Message(loaded), DecodedRecord::Message(oracle)) => {
            fields(loaded.value(), oracle) && loaded.request() == derived(oracle.request.as_ref())
        }
        (ConsumerRecord::Excise(loaded), DecodedRecord::Excise(oracle)) => {
            fields(loaded.value(), oracle) && loaded.request() == derived(oracle.request.as_ref())
        }
        _ => false,
    }
}

/// A [`Faulty`] tier failure.
#[derive(Debug, Error)]
pub(crate) enum Faulted<E: StdError + 'static> {
    #[error("injected fault")]
    Fault,
    #[error(transparent)]
    Tier(E),
}

impl<E: StdError + ClassifyError + 'static> ClassifyError for Faulted<E> {
    fn classify_error(&self) -> ErrorCategory {
        match self {
            Self::Fault => ErrorCategory::Transient,
            Self::Tier(error) => error.classify_error(),
        }
    }
}
