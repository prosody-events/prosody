//! The send positions and the call limit of the held work, against a model.
//!
//! A trace of calls sends records to a pool of keys, commits, discards a
//! failed call, and starts the next call. The model keeps plain lists, and
//! sums them for each check.

use super::call::Counts;
use super::{HeldWork, Record, Weight};
use crate::Topic;
use crate::record::{RecordId, Sender};
use color_eyre::eyre::{Result, bail, ensure};
use quickcheck::{Arbitrary, Gen, QuickCheck, TestResult};
use std::collections::HashMap;
use uuid::Uuid;

/// The topic of every record.
const TOPIC: &str = "out";

/// The pool sizes of the keys. They sit at both sides of the move of the
/// counts into an index, and far above it.
const POOLS: [u16; 5] = [3, 63, 64, 65, 300];

/// One step of a trace.
#[derive(Clone, Copy, Debug)]
enum Op {
    /// A send to key `key` of the pool, of `bytes` bytes.
    Send { key: u16, bytes: usize },
    /// A commit, which takes the unflushed work.
    Commit,
    /// The discard of the running call after it failed.
    Discard,
    /// The end of the running call, and the start of the next one.
    Next,
}

/// A trace, and the limit of each call. `limit` is `None` for a partition
/// that does not send transactionally.
#[derive(Clone, Debug)]
struct Trace {
    ops: Vec<Op>,
    limit: Option<Weight>,
}

/// The model of one call: what each send held, and the count of each key.
#[derive(Default)]
struct CallModel {
    /// The bytes of each record that the call held, also the flushed ones.
    held: Vec<usize>,
    /// The records of `held` when the layer of the call started.
    layer: usize,
    refused: bool,
    counts: HashMap<u16, u32>,
}

impl Arbitrary for Trace {
    fn arbitrary(g: &mut Gen) -> Self {
        let pool = *g.choose(&POOLS).unwrap_or(&3);
        let length = usize::arbitrary(g) % 400;
        let op = |g: &mut Gen| match u8::arbitrary(g) % 40 {
            0 => Op::Commit,
            1 => Op::Discard,
            2 => Op::Next,
            _ => Op::Send {
                key: u16::arbitrary(g) % pool,
                bytes: usize::arbitrary(g) % 64,
            },
        };
        let limit = bool::arbitrary(g).then(|| Weight {
            records: usize::arbitrary(g) % 80,
            bytes: usize::arbitrary(g) % 3_000,
        });
        Self {
            ops: (0..length).map(|_| op(g)).collect(),
            limit,
        }
    }

    /// Drops one op at a time.
    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        let (ops, limit) = (self.ops.clone(), self.limit);
        Box::new((0..ops.len()).rev().map(move |at| {
            let mut ops = ops.clone();
            ops.remove(at);
            Self { ops, limit }
        }))
    }
}

/// Each send of a call gets the count of the earlier sends of the call to
/// its key, also after the counts move into an index. A call of a partition
/// that sends transactionally holds at most its limit, across its commits.
/// The first record over the limit fails, and so does each later record of
/// the call. The call then holds none of its records since the layer
/// started, and the next flush fails. A discard restores what the call held
/// when the layer started, and clears the refusal.
#[test]
fn prop_calls_count_their_sends_within_the_limit() {
    QuickCheck::new().quickcheck((|trace| check(&trace)) as fn(Trace) -> TestResult);
}

fn check(trace: &Trace) -> TestResult {
    let mut held = HeldWork::default();
    let mut call = CallModel::default();
    let mut source = 0_u128;
    held.start_call(Uuid::from_u128(source));
    // The bytes of the unflushed records, and whether a closed call refused.
    let mut unflushed = Vec::new();
    let mut refused = false;

    for (at, op) in trace.ops.iter().enumerate() {
        match *op {
            Op::Send { key, bytes } => {
                let name = key.to_string();
                let sender = held.next_sender(TOPIC.into(), &name);
                let count = call.counts.entry(key).or_default();
                let expected = (Uuid::from_u128(source), *count);
                *count += 1;
                if position(sender) != Some(expected) {
                    return TestResult::error(format!("op {at}: {sender:?}, not {expected:?}"));
                }

                let record = record(TOPIC.into(), &name, sender);
                let pushed = held.push(record, trace.limit.map(|limit| (limit, bytes)));
                let fits = trace.limit.is_none_or(|limit| {
                    call.held.len() < limit.records
                        && call.held.iter().sum::<usize>() + bytes <= limit.bytes
                });
                if call.refused || !fits {
                    call.refused = true;
                    let layer = call.held.len() - call.layer;
                    unflushed.truncate(unflushed.len() - layer);
                    call.held.truncate(call.layer);
                } else {
                    call.held.push(bytes);
                    unflushed.push(bytes);
                }
                if pushed.is_ok() == call.refused {
                    return TestResult::error(format!(
                        "op {at}: the push gave {pushed:?}, the model refused {}",
                        call.refused
                    ));
                }
            }
            Op::Commit => {
                let taken = held.take_unflushed();
                let flushed = taken.sends.len();
                let fails = refused || call.refused;
                if flushed != unflushed.len() || taken.refused.is_some() != fails {
                    return TestResult::error(format!(
                        "op {at}: the commit took {flushed} records, refused {}; the model {} \
                         records, refused {fails}",
                        taken.refused.is_some(),
                        unflushed.len()
                    ));
                }
                unflushed.clear();
                refused = false;
                call.layer = call.held.len();
            }
            Op::Discard => {
                held.discard_call();
                let layer = call.held.len() - call.layer;
                unflushed.truncate(unflushed.len() - layer);
                call.held.truncate(call.layer);
                call.refused = false;
            }
            Op::Next => {
                held.close_call();
                refused |= call.refused;
                source += 1;
                held.start_call(Uuid::from_u128(source));
                call = CallModel::default();
            }
        }

        // Only a call with a limit counts what it holds.
        let counted = trace.limit.map_or_else(Weight::default, |_| Weight {
            records: call.held.len(),
            bytes: call.held.iter().sum(),
        });
        if held.call.held != counted || held.unflushed.sends.len() != unflushed.len() {
            return TestResult::error(format!(
                "op {at}: the call held {:?} with {} unflushed records; the model {counted:?} \
                 with {}",
                held.call.held,
                held.unflushed.sends.len(),
                unflushed.len()
            ));
        }
        if let Some(limit) = trace.limit
            && !counted.fits(limit)
        {
            return TestResult::error(format!(
                "op {at}: the call holds {counted:?} over {limit:?}"
            ));
        }
    }
    TestResult::passed()
}

/// One call to 10,000 distinct keys moves its counts into an index, and
/// gives every send its position: each first send gets zero, and each repeat
/// gets one more than the send before it to the same key.
#[test]
fn many_keys_count_in_an_index() -> Result<()> {
    const KEYS: u32 = 10_000;
    let mut held = HeldWork::default();
    let source = Uuid::from_u128(1);
    held.start_call(source);
    for round in 0..3 {
        for key in 0..KEYS {
            let sender = held.next_sender(TOPIC.into(), &key.to_string());
            ensure!(
                position(sender) == Some((source, round)),
                "send {round} to key {key} got {sender:?}"
            );
        }
    }
    let Counts::Indexed(index) = &held.call.counts else {
        bail!("the counts of {KEYS} keys stay in a list");
    };
    ensure!(
        index.len() == KEYS as usize,
        "the index has {} keys",
        index.len()
    );

    held.start_call(Uuid::from_u128(2));
    ensure!(
        matches!(held.call.counts, Counts::Listed(_)),
        "the next call keeps the index"
    );
    Ok(())
}

/// A record with no payload to `topic` and `key` from `sender`.
fn record(topic: Topic, key: &str, sender: Sender) -> Record {
    Record::new(
        topic,
        key,
        None,
        RecordId::derived(sender, topic, key, None),
    )
}

/// The source and the position of a handler send.
fn position(sender: Sender) -> Option<(Uuid, u32)> {
    match sender {
        Sender::Handler { source, sends } => Some((source, sends)),
        Sender::FailureTopic { .. } => None,
    }
}
