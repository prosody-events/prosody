//! The send positions and the call limit of the held work, against a model.
//!
//! A trace of calls sends records to a pool of topics and keys, commits,
//! discards a failed call, and starts the next call. The model keeps plain
//! lists, and sums them for each check.

use super::admission::DESTINATIONS;
use super::call::Counts;
use super::{BatchAccessError, CallLimitError, HeldWork, Record, Weight};
use crate::Topic;
use crate::record::{RecordId, Sender};
use color_eyre::eyre::{Result, bail, ensure};
use quickcheck::{Arbitrary, Gen, QuickCheck, TestResult};
use std::collections::{BTreeSet, HashMap};
use uuid::Uuid;

/// The topic of the records of a call to one topic.
const TOPIC: &str = "out";

/// The pool sizes of the keys. They sit at both sides of the move of the
/// counts into an index, and far above it.
const POOLS: [u16; 5] = [3, 63, 64, 65, 300];

/// How rarely an op ends a call or its layer. Three op values in each
/// spread do.
const SPREADS: [u16; 2] = [40, 400];

/// The pool sizes of the topics. They sit at both sides of the destinations
/// of one transaction.
const TOPICS: [u8; 4] = [1, 2, DESTINATIONS as u8, DESTINATIONS as u8 + 8];

/// One step of a trace.
#[derive(Clone, Copy, Debug)]
enum Op {
    /// A send to topic `topic` and key `key` of the pools, of `bytes` bytes.
    Send { topic: u8, key: u16, bytes: usize },
    /// A commit, which takes the unflushed work.
    Commit,
    /// The discard of the running call after it failed.
    Discard,
    /// The end of the running call, and the start of the next one.
    Next,
    /// Starts the same call again after the prefix finishes.
    Replay,
}

/// A trace, and the limit of each call. `limit` is `None` for a partition
/// that does not send transactionally.
#[derive(Clone, Debug)]
struct Trace {
    ops: Vec<Op>,
    limit: Option<Weight>,
}

/// The model of one call: what each send held, and the count of each topic
/// and key.
#[derive(Default)]
struct CallModel {
    /// The topic and the bytes of each record that the call held, also the
    /// ones that a commit took.
    held: Vec<(u8, usize)>,
    /// The unflushed records of the call since its layer started.
    layer: usize,
    refused: Option<CallLimitError>,
    counts: HashMap<(u8, u16), u32>,
}

impl Arbitrary for Trace {
    fn arbitrary(g: &mut Gen) -> Self {
        let pool = *g.choose(&POOLS).unwrap_or(&3);
        let topics = *g.choose(&TOPICS).unwrap_or(&1);
        // A `usize` stays below the size of the generator, so draw the
        // counts from fixed-width integers.
        let length = usize::from(u16::arbitrary(g)) % 400;
        // A wide spread gives long calls, which reach the destinations of
        // one transaction.
        let spread = *g.choose(&SPREADS).unwrap_or(&40);
        // Above the destinations of one transaction, the topics take turns,
        // so a few dozen sends reach a topic over the limit.
        let op = |g: &mut Gen, at: usize| match u16::arbitrary(g) % spread {
            0 => Op::Commit,
            1 => Op::Discard,
            2 => Op::Next,
            _ => Op::Send {
                topic: if usize::from(topics) > DESTINATIONS {
                    u8::try_from(at % usize::from(topics)).unwrap_or(0)
                } else {
                    u8::arbitrary(g) % topics
                },
                key: u16::arbitrary(g) % pool,
                bytes: usize::from(u8::arbitrary(g)) % 64,
            },
        };
        let limit = bool::arbitrary(g).then(|| Weight {
            records: usize::from(u8::arbitrary(g)) % 160,
            bytes: usize::from(u16::arbitrary(g)) % 6_000,
        });
        Self {
            ops: (0..length).map(|at| op(g, at)).collect(),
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
/// its topic and key, also after the counts move into an index. A call of a
/// partition that sends transactionally holds at most its limit and
/// [`DESTINATIONS`] topics across its commits. The first record over a
/// limit fails with that limit, and each later send of the call fails with
/// the same error before it gets a position. The call then holds none of its
/// records since the layer started, and the next flush fails with the error.
/// A discard restores the counts of the earlier calls and clears the refusal.
///
/// The sends since the last commit form one transaction, also across calls.
/// They stay within the same limit. A record that fits its call but not the
/// transaction refuses the call with [`CallLimitError::Run`].
#[test]
fn prop_calls_count_their_sends_within_the_limit() {
    QuickCheck::new().quickcheck(check_discard_and_trace as fn(u8, Trace) -> TestResult);
}

fn check_discard_and_trace(bytes: u8, trace: Trace) -> TestResult {
    let bytes = usize::from(bytes) + 1;
    let send = Op::Send {
        topic: 0,
        key: 0,
        bytes,
    };
    for (records, max_bytes) in [(2, usize::MAX), (usize::MAX, 2 * bytes)] {
        let limit = Some(Weight {
            records,
            bytes: max_bytes,
        });
        for over in [false, true] {
            let mut ops = vec![send, Op::Next, send];
            if over {
                ops.push(send);
            }
            ops.extend([Op::Discard, Op::Commit, Op::Replay, send, send, Op::Commit]);
            let result = check(Trace { ops, limit });
            if result.is_failure() {
                return result;
            }
        }
    }
    check(trace)
}

fn check(trace: Trace) -> TestResult {
    let mut held = HeldWork::default();
    let mut call = CallModel::default();
    let mut source = 0_u128;
    held.start_call(Uuid::from_u128(source));
    // The topic and the bytes of each unflushed record, and the error of a
    // closed call.
    let mut unflushed: Vec<(u8, usize)> = Vec::new();
    let mut refused = None;

    for (at, op) in trace.ops.into_iter().enumerate() {
        match op {
            Op::Send { topic, key, bytes } => {
                let model = (&mut call, &mut unflushed);
                let sent = send_one(&mut held, model, source, trace.limit, (topic, key, bytes));
                if let Err(message) = sent {
                    return TestResult::error(format!("op {at}: {message}"));
                }
            }
            Op::Commit => {
                let taken = held.take_unflushed();
                let flushed = taken.sends.len();
                let fails = refused.or(call.refused);
                if flushed != unflushed.len() || taken.refused != fails {
                    return TestResult::error(format!(
                        "op {at}: the commit took {flushed} records, refused {:?}; the model {} \
                         records, refused {fails:?}",
                        taken.refused,
                        unflushed.len()
                    ));
                }
                unflushed.clear();
                refused = None;
                call.layer = 0;
            }
            Op::Discard => {
                held.discard_call();
                unflushed.truncate(unflushed.len() - call.layer);
                call.layer = 0;
                call.held.clear();
                call.refused = None;
            }
            Op::Next | Op::Replay => {
                held.close_call();
                refused = refused.or(call.refused);
                if matches!(op, Op::Next) {
                    source += 1;
                }
                held.start_call(Uuid::from_u128(source));
                call = CallModel::default();
            }
        }

        if held.refusal::<()>().is_some() != call.refused.is_some() {
            return TestResult::error(format!(
                "op {at}: the refusal differed from {:?}",
                call.refused
            ));
        }

        // Only a call with a limit counts what it holds.
        let counted = trace.limit.map_or_else(Weight::default, |_| call.weight());
        let open = trace
            .limit
            .map_or_else(Weight::default, |_| weight(&unflushed));
        if held.call.held.weight != counted
            || held.open.weight != open
            || held.unflushed.sends.len() != unflushed.len()
        {
            return TestResult::error(format!(
                "op {at}: the call held {:?}, the transaction {:?} with {} records; the model \
                 {counted:?}, {open:?} with {}",
                held.call.held.weight,
                held.open.weight,
                held.unflushed.sends.len(),
                unflushed.len()
            ));
        }
        if let Some(limit) = trace.limit {
            let topics = distinct(&unflushed);
            if over(limit, counted, call.topics()).is_some() || over(limit, open, topics).is_some()
            {
                return TestResult::error(format!(
                    "op {at}: the call holds {counted:?} to {} topics, the transaction {open:?} \
                     to {topics} topics, over {limit:?}",
                    call.topics()
                ));
            }
        }
    }
    TestResult::passed()
}

/// Sends one record of `send`, a topic, a key, and bytes, and checks the
/// position and the push against the model: the call, and the bytes of the
/// unflushed records.
fn send_one(
    held: &mut HeldWork,
    (call, unflushed): (&mut CallModel, &mut Vec<(u8, usize)>),
    source: u128,
    limit: Option<Weight>,
    send: (u8, u16, usize),
) -> Result<(), String> {
    let (topic, key, bytes) = send;
    let name = key.to_string();
    let topic_name = Topic::from(format!("{TOPIC}-{topic}").as_str());
    let sender = match (held.next_sender(topic_name, &name), call.refused) {
        (Ok(sender), None) => sender,
        (Err(BatchAccessError::CallLimit(error)), Some(model)) if error == model => {
            return Ok(());
        }
        (sender, model) => {
            return Err(format!(
                "the sender was {sender:?}, the model refused {model:?}"
            ));
        }
    };
    let count = call.counts.entry((topic, key)).or_default();
    let expected = (Uuid::from_u128(source), *count);
    *count += 1;
    if position(sender) != Some(expected) {
        return Err(format!("{sender:?}, not {expected:?}"));
    }

    let record = record(topic_name, &name, sender);
    let pushed = held.push(record, limit.map(|limit| (limit, bytes)));
    if let Some(limit) = limit {
        let mut open = unflushed.clone();
        open.push((topic, bytes));
        call.refused = (call.refused)
            .or_else(|| call.over(limit, topic, bytes))
            .or_else(|| over(limit, weight(&open), distinct(&open)).map(|_| CallLimitError::Run));
    }
    if call.refused.is_some() {
        unflushed.truncate(unflushed.len() - call.layer);
        call.layer = 0;
        call.held.clear();
    } else {
        call.held.push((topic, bytes));
        call.layer += 1;
        unflushed.push((topic, bytes));
    }
    let expected = call.refused.map_or(Ok(()), Err);
    let matches = match (&pushed, &expected) {
        (Ok(()), Ok(())) => true,
        (Err(BatchAccessError::CallLimit(error)), Err(model)) => error == model,
        _ => false,
    };
    if !matches {
        return Err(format!("the push gave {pushed:?}, the model {expected:?}"));
    }
    Ok(())
}

impl CallModel {
    /// The records and bytes that the call holds.
    fn weight(&self) -> Weight {
        weight(&self.held)
    }

    /// The distinct topics that the call holds.
    fn topics(&self) -> usize {
        distinct(&self.held)
    }

    /// The first limit, in the order records, bytes, topics, that one more
    /// record of `bytes` to `topic` breaks.
    fn over(&self, limit: Weight, topic: u8, bytes: usize) -> Option<CallLimitError> {
        let mut held = self.held.clone();
        held.push((topic, bytes));
        over(limit, weight(&held), distinct(&held))
    }
}

/// The records and bytes of `records`, each a topic and its bytes.
fn weight(records: &[(u8, usize)]) -> Weight {
    Weight {
        records: records.len(),
        bytes: records.iter().map(|(_, bytes)| bytes).sum(),
    }
}

/// The distinct topics of `records`.
fn distinct(records: &[(u8, usize)]) -> usize {
    let topics: BTreeSet<u8> = records.iter().map(|(topic, _)| *topic).collect();
    topics.len()
}

/// The first limit of `limit`, in the order records, bytes, topics, that
/// `weight` to `topics` topics breaks.
fn over(limit: Weight, weight: Weight, topics: usize) -> Option<CallLimitError> {
    if weight.records > limit.records {
        return Some(CallLimitError::Records {
            required: weight.records,
            available: limit.records,
        });
    }
    if weight.bytes > limit.bytes {
        return Some(CallLimitError::Bytes {
            required: weight.bytes,
            available: limit.bytes,
        });
    }
    (topics > DESTINATIONS).then_some(CallLimitError::Destinations {
        required: topics,
        available: DESTINATIONS,
    })
}

/// A call that commits records and then sends more is refused once all of
/// its records exceed the limit of the call. The commit does not restart the
/// count. The refused call then holds none of its records since the commit.
#[test]
fn a_commit_keeps_the_count_of_its_call() -> Result<()> {
    const COMMITTED: usize = 3;
    let limit = Weight {
        records: COMMITTED + 1,
        bytes: usize::MAX,
    };
    let mut held = HeldWork::default();
    held.start_call(Uuid::from_u128(1));
    let send = |held: &mut HeldWork, key: usize| {
        let key = key.to_string();
        let sender = held.next_sender(TOPIC.into(), &key)?;
        held.push(record(TOPIC.into(), &key, sender), Some((limit, 1)))
    };
    for key in 0..COMMITTED {
        send(&mut held, key)?;
    }
    let taken = held.take_unflushed();
    ensure!(
        taken.sends.len() == COMMITTED,
        "the commit took {} records",
        taken.sends.len()
    );

    send(&mut held, COMMITTED)?;
    let over = send(&mut held, COMMITTED + 1);
    let expected = CallLimitError::Records {
        required: COMMITTED + 2,
        available: COMMITTED + 1,
    };
    ensure!(
        matches!(over, Err(BatchAccessError::CallLimit(error)) if error == expected),
        "the send after the commit gave {over:?}, not {expected:?}"
    );
    let kept = held.unflushed.sends.len();
    ensure!(
        kept == 0,
        "the refused call still holds {kept} records since the commit"
    );
    Ok(())
}

/// A call to [`DESTINATIONS`] topics holds its records, and its first record
/// to one more topic fails with the destinations of one transaction. Its
/// later records to a known topic fail with the same error.
#[test]
fn a_call_holds_the_destinations_of_one_transaction() -> Result<()> {
    let limit = Weight {
        records: usize::MAX,
        bytes: usize::MAX,
    };
    let mut held = HeldWork::default();
    held.start_call(Uuid::from_u128(1));
    let send = |held: &mut HeldWork, topic: usize| {
        let topic = Topic::from(format!("{TOPIC}-{topic}").as_str());
        let sender = held.next_sender(topic, TOPIC)?;
        held.push(record(topic, TOPIC, sender), Some((limit, 1)))
    };
    for topic in 0..DESTINATIONS {
        send(&mut held, topic)?;
    }

    let expected = CallLimitError::Destinations {
        required: DESTINATIONS + 1,
        available: DESTINATIONS,
    };
    for topic in [DESTINATIONS, 0] {
        let over = send(&mut held, topic);
        ensure!(
            matches!(over, Err(BatchAccessError::CallLimit(error)) if error == expected),
            "the send to topic {topic} gave {over:?}, not {expected:?}"
        );
    }
    Ok(())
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
            let sender = held.next_sender(TOPIC.into(), &key.to_string())?;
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
