//! Properties of the tiered loader.
//!
//! [`run_trace`] drives a loader over an oracle backstop and a durable tier
//! with injected faults. After every operation it checks five invariants:
//!
//! - every successful load answers the oracle's record, field for field, with
//!   the request that its reader answers;
//! - each load fetches from the backstop at most once;
//! - a load fails only when it reached the failing backstop;
//! - a record in the loader's memory tier keeps the load away from the durable
//!   tier and the backstop;
//! - a healthy durable tier that holds a record keeps the load away from the
//!   backstop, and it holds exactly the records the model says it holds.
//!
//! The durable tier is [`MemoryTier`], which runs the Cassandra tier's row
//! encoding. The Cassandra tier's tests prove that its rows round-trip.

use super::super::load_span;
use super::{RecordTier, TieredLoader};
use crate::consumer::decode::DecodedRecord;
use crate::consumer::message::ConsumerMessageValue;
use crate::loader::MessageLoader;
use crate::otel::SpanRelation;
use crate::subsystem::SubsystemName;
use crate::test_util::{
    ModelProperty, TEST_RUNTIME, assert_span_relation, captured_spans, sampled_remote_context,
};
use crate::{Offset, Topic};
use color_eyre::Result;
use opentelemetry::trace::TraceContextExt as _;
use quickcheck::{Arbitrary, Gen, QuickCheck};
use serde_json::Value;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use tokio::join;

pub(crate) mod support;

use support::{ArbRecord, MemoryTier, OracleBackstop, RESPONDER, same, same_stored};

/// The subsystems of the loaders under test. One row serves each of them, and
/// a loader that answers no subsystem receives no request.
const READERS: [Option<&str>; 3] = [None, Some(RESPONDER), Some("ledger")];

/// The memory tier capacity of each loader. It is far above the largest pool,
/// so the memory tier never evicts and the model knows what it holds.
const MEMORY_CAPACITY: usize = 64;

/// A pool of records at offsets `0..n` and the operations over them.
#[derive(Clone, Debug)]
struct Trace {
    records: Vec<ArbRecord>,
    ops: Vec<Op>,
}

/// One loader call. An index wraps around the pool, and a reader index wraps
/// around [`READERS`], so every shrink stays valid.
#[derive(Clone, Copy, Debug)]
enum Op {
    Load(usize, usize, Faults),
    Cache(usize, Faults),
}

/// The faults injected during one operation.
#[derive(Clone, Copy, Debug)]
struct Faults {
    read: bool,
    write: bool,
    backstop: bool,
}

impl Arbitrary for Faults {
    fn arbitrary(g: &mut Gen) -> Self {
        let mut fault = || u8::arbitrary(g) % 4 == 0;
        Self {
            read: fault(),
            write: fault(),
            backstop: fault(),
        }
    }

    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        Box::new(
            (self.read, self.write, self.backstop)
                .shrink()
                .map(|(read, write, backstop)| Self {
                    read,
                    write,
                    backstop,
                }),
        )
    }
}

impl Arbitrary for Op {
    fn arbitrary(g: &mut Gen) -> Self {
        let index = usize::arbitrary(g);
        if u8::arbitrary(g) % 3 == 0 {
            Self::Cache(index, Faults::arbitrary(g))
        } else {
            Self::Load(index, usize::arbitrary(g), Faults::arbitrary(g))
        }
    }

    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        match *self {
            Self::Load(index, reader, faults) => Box::new(
                (index, reader, faults)
                    .shrink()
                    .map(|(i, r, f)| Self::Load(i, r, f)),
            ),
            Self::Cache(index, faults) => {
                Box::new((index, faults).shrink().map(|(i, f)| Self::Cache(i, f)))
            }
        }
    }
}

impl Arbitrary for Trace {
    fn arbitrary(g: &mut Gen) -> Self {
        let records = (0..=usize::arbitrary(g) % 6)
            .map(|_| ArbRecord::arbitrary(g))
            .collect();
        let ops = (0..=usize::arbitrary(g) % 30)
            .map(|_| Op::arbitrary(g))
            .collect();
        Self { records, ops }
    }

    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        Box::new(
            (self.records.clone(), self.ops.clone())
                .shrink()
                .filter(|(records, _)| !records.is_empty())
                .map(|(records, ops)| Self { records, ops }),
        )
    }
}

/// Runs `trace` against loaders over one [`MemoryTier`] and checks it against
/// the oracle and the model after every operation.
async fn run_trace(trace: &Trace) -> Result<bool> {
    let topic = Topic::from("orders");
    let records: Vec<_> = (0..)
        .zip(&trace.records)
        .map(|(offset, record)| record.decoded(topic, offset))
        .collect();
    let backstop = OracleBackstop::new(records.clone());
    let tier = MemoryTier::new();
    let responders = READERS
        .iter()
        .map(|name| name.map(SubsystemName::try_new).transpose())
        .collect::<Result<Vec<_>, _>>()?;
    let loaders: Vec<_> = responders
        .iter()
        .map(|responder| {
            TieredLoader::from_parts(
                tier.clone(),
                backstop.clone(),
                MEMORY_CAPACITY,
                4,
                responder.clone(),
                SpanRelation::default(),
            )
        })
        .collect();
    let mut durable = vec![false; records.len()];
    let mut memory = vec![vec![false; records.len()]; READERS.len()];

    for op in &trace.ops {
        let (Op::Load(index, _, faults) | Op::Cache(index, faults)) = *op;
        let at = index % records.len();
        let offset = Offset::try_from(at)?;
        tier.read.store(faults.read, Ordering::Relaxed);
        tier.write.store(faults.write, Ordering::Relaxed);
        backstop.fails.store(faults.backstop, Ordering::Relaxed);
        let before = backstop.fetches.load(Ordering::Relaxed);
        let reads_before = tier.reads.load(Ordering::Relaxed);

        if let Op::Load(_, reader, _) = *op {
            let reader = reader % READERS.len();
            let resident = memory[reader][at];
            let (loader, reader_name) = (&loaders[reader], &responders[reader]);
            let (first, second) = join!(
                loader.load_message(topic, 0, offset),
                loader.load_message(topic, 0, offset),
            );
            let results = [first, second];
            let fetched = backstop.fetches.load(Ordering::Relaxed) - before;
            let read = tier.reads.load(Ordering::Relaxed) - reads_before;
            let failed = results.iter().filter(|result| result.is_err()).count();
            if fetched > results.len()
                || failed > fetched
                || (failed > 0 && !faults.backstop)
                || (durable[at] && !faults.read && fetched > 0)
                || (resident && fetched + read > 0)
            {
                return Ok(false);
            }
            for answer in results.iter().flatten() {
                if !same(answer, &records[at], reader_name.as_ref()) {
                    return Ok(false);
                }
            }
            durable[at] |= fetched > 0 && !faults.backstop && !faults.write;
            memory[reader][at] |= failed < results.len();
        } else {
            loaders[0].cache_record(records[at].clone()).await;
            durable[at] |= !faults.write;
            memory[0][at] = true;
        }

        tier.read.store(false, Ordering::Relaxed);
        tier.write.store(false, Ordering::Relaxed);
        for ((at, record), offset) in records.iter().enumerate().zip(0..) {
            let matches = match tier.get((topic, 0_i32, offset)).await {
                None => !durable[at],
                Some(stored) => durable[at] && same_stored(stored, record)?,
            };
            if !matches {
                return Ok(false);
            }
        }
    }
    Ok(true)
}

/// The in-memory durable tier satisfies every invariant of [`run_trace`].
#[test]
fn memory_tier_loads_match_the_oracle() {
    QuickCheck::new().quickcheck(ModelProperty(|trace: Trace| {
        TEST_RUNTIME.block_on(run_trace(&trace))
    }));
}

/// The "load" span parents on the producer-propagated context under
/// child-of and links back to it under follows-from.
#[test]
fn load_span_connects_to_producer_context() -> Result<()> {
    let context = sampled_remote_context();
    let target = context.span().span_context().clone();

    for relation in [SpanRelation::Child, SpanRelation::FollowsFrom] {
        let record = DecodedRecord::Message(Arc::new(ConsumerMessageValue::<Value> {
            parent_context: context.clone(),
            ..ConsumerMessageValue::default()
        }));
        let spans = captured_spans(move || {
            let _span = load_span(record.meta(), "kafka", relation);
        });
        assert_span_relation(&spans, "load", relation, &target)?;
    }
    Ok(())
}

#[test]
fn prefetch_uses_only_spare_capacity_and_the_durable_tier() {
    QuickCheck::new().quickcheck(ModelProperty(|record: ArbRecord| {
        TEST_RUNTIME.block_on(async {
            let topic = Topic::from("orders");
            let record = record.decoded(topic, 0);
            let tier = MemoryTier::new();
            let source = OracleBackstop::new(vec![]);
            let loader = TieredLoader::from_parts(
                tier.clone(),
                source.clone(),
                MEMORY_CAPACITY,
                1,
                None,
                SpanRelation::default(),
            );
            let held = loader.semaphore.acquire().await?;
            loader.prefetch(topic, 0, 0).await;
            assert_eq!(tier.reads.load(Ordering::Relaxed), 0);
            drop(held);

            loader.prefetch(topic, 0, 0).await;
            tier.put(&record).await;
            loader.prefetch(topic, 0, 0).await;
            loader.prefetch(topic, 0, 0).await;
            let answer = loader.try_load_message(topic, 0, 0).await?;
            assert_eq!(tier.reads.load(Ordering::Relaxed), 2);
            assert_eq!(source.fetches.load(Ordering::Relaxed), 0);
            Ok(same(&answer, &record, None))
        })
    }));
}
