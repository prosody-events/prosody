//! Properties of the tiered loader.
//!
//! [`run_trace`] drives a loader over an oracle backstop and a durable tier
//! with injected faults. After every operation it checks three invariants:
//!
//! - every successful load answers the oracle's record, field for field;
//! - a load fails only when it reached the failing backstop;
//! - two concurrent loads of one record share one healthy backstop fetch;
//! - a healthy durable tier that holds a record keeps the load away from the
//!   backstop, and it holds exactly the records the model says it holds.
//!
//! The runner is generic over the durable tier. This module runs it on
//! [`MemoryTier`]; the Cassandra tier's tests run it on Cassandra.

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
use tokio::sync::Semaphore;
use tracing::Span;

pub(crate) mod support;

use support::{ArbRecord, Faulty, MemoryTier, OracleBackstop, RESPONDER, same};

/// A pool of records at offsets `0..n` and the operations over them.
#[derive(Clone, Debug)]
pub(crate) struct Trace {
    records: Vec<ArbRecord>,
    oversize: bool,
    ops: Vec<Op>,
}

impl Trace {
    /// The durable tier's payload limit: zero skips every message.
    pub(crate) fn max_bytes(&self) -> usize {
        if self.oversize { 0 } else { 1 << 20 }
    }
}

/// One loader call. An index wraps around the pool, so every shrink stays
/// valid.
#[derive(Clone, Copy, Debug)]
enum Op {
    Load(usize, Faults),
    Cache(usize, Faults),
}

/// The faults injected during one operation.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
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
}

impl Arbitrary for Trace {
    fn arbitrary(g: &mut Gen) -> Self {
        let records = (0..=usize::arbitrary(g) % 6)
            .map(|_| ArbRecord::arbitrary(g))
            .collect();
        let ops = (0..=usize::arbitrary(g) % 30)
            .map(|_| {
                let index = usize::arbitrary(g);
                if u8::arbitrary(g) % 3 == 0 {
                    Op::Cache(index, Faults::arbitrary(g))
                } else {
                    Op::Load(index, Faults::arbitrary(g))
                }
            })
            .collect();
        Self {
            records,
            oversize: u8::arbitrary(g) % 4 == 0,
            ops,
        }
    }

    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        let this = self.clone();
        let without_ops = (0..self.ops.len()).map({
            let this = this.clone();
            move |skip| {
                let mut trace = this.clone();
                trace.ops.remove(skip);
                trace
            }
        });
        let without_faults = (0..self.ops.len()).filter_map({
            let this = this.clone();
            move |at| {
                let mut trace = this.clone();
                let (Op::Load(_, faults) | Op::Cache(_, faults)) = &mut trace.ops[at];
                let faulted = *faults != Faults::default();
                *faults = Faults::default();
                faulted.then_some(trace)
            }
        });
        let fewer_records = (self.records.len() > 1).then(|| {
            let mut trace = this.clone();
            trace.records.pop();
            trace
        });
        let simpler_records = (0..self.records.len()).flat_map({
            let this = this.clone();
            move |at| {
                let this = this.clone();
                this.records[at].shrink().map(move |record| {
                    let mut trace = this.clone();
                    trace.records[at] = record;
                    trace
                })
            }
        });
        Box::new(
            without_ops
                .chain(without_faults)
                .chain(fewer_records)
                .chain(simpler_records)
                .chain(self.oversize.then(|| Self {
                    oversize: false,
                    ..this.clone()
                })),
        )
    }
}

/// Runs `trace` against a loader over `tier` and checks it against the
/// oracle and the model after every operation. `topic` must hold no rows in
/// `tier`, and `tier` must skip payloads larger than [`Trace::max_bytes`].
///
/// # Errors
///
/// Returns an error when the tier fails while no fault is injected.
pub(crate) async fn run_trace<T: RecordTier<Value>>(
    tier: T,
    topic: Topic,
    trace: &Trace,
) -> Result<bool> {
    let records: Vec<_> = (0..)
        .zip(&trace.records)
        .map(|(offset, record)| record.decoded(topic, offset))
        .collect();
    let backstop = OracleBackstop::new(records.clone());
    let tier = Faulty::new(tier);
    let responder = SubsystemName::try_new(RESPONDER)?;
    let loader = TieredLoader::from_parts(
        tier.clone(),
        backstop.clone(),
        1,
        4,
        Some(responder.clone()),
        SpanRelation::default(),
    );
    let permits = Arc::new(Semaphore::new(Semaphore::MAX_PERMITS));
    let fits = |at: usize| matches!(records[at], DecodedRecord::Excise(_)) || !trace.oversize;
    let mut durable = vec![false; records.len()];

    for op in &trace.ops {
        let (Op::Load(index, faults) | Op::Cache(index, faults)) = *op;
        let at = index % records.len();
        let offset = Offset::try_from(at)?;
        tier.read.store(faults.read, Ordering::Relaxed);
        tier.write.store(faults.write, Ordering::Relaxed);
        backstop.fails.store(faults.backstop, Ordering::Relaxed);
        let before = backstop.fetches.load(Ordering::Relaxed);

        if let Op::Load(..) = op {
            let results = join!(
                loader.load_message(topic, 0, offset),
                loader.load_message(topic, 0, offset),
            );
            let fetched = backstop.fetches.load(Ordering::Relaxed) - before;
            if (fetched > 1 && !faults.backstop) || (durable[at] && !faults.read && fetched > 0) {
                return Ok(false);
            }
            for result in [results.0, results.1] {
                match result {
                    Ok(answer) if same(&answer, &records[at]) => {}
                    Err(_) if fetched > 0 && faults.backstop => {}
                    _ => return Ok(false),
                }
            }
            durable[at] |= fetched == 1 && !faults.backstop && !faults.write && fits(at);
        } else {
            let record = records[at].clone().into_record(
                Arc::clone(&permits).acquire_owned().await?,
                None,
                |_| Span::none(),
            );
            loader.cache_record(&record).await;
            durable[at] |= !faults.write && fits(at);
        }

        tier.read.store(false, Ordering::Relaxed);
        tier.write.store(false, Ordering::Relaxed);
        for ((at, record), offset) in records.iter().enumerate().zip(0..) {
            let stored = tier.tier.get((topic, 0_i32, offset)).await?;
            let matches = match stored {
                None => !durable[at],
                Some(stored) => {
                    let permit = Arc::clone(&permits).acquire_owned().await?;
                    let stored = stored.into_record(permit, Some(&responder), |_| Span::none());
                    durable[at] && same(&stored, record)
                }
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
        TEST_RUNTIME.block_on(run_trace(
            MemoryTier::new(trace.max_bytes()),
            Topic::from("orders"),
            &trace,
        ))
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
