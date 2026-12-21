//! The passes against a model of the partition logs.
//!
//! The model logs hold records of other writers, transaction markers, and
//! the outputs of the batch. Each output committed or aborted, and
//! compaction can remove it. The model derives what a `read_committed` and a
//! `read_uncommitted` read observe, interleaves the partitions, and can cut
//! either read short, as a timeout does. The byte limit of the proof is the
//! size of the batch, one byte less, or unbounded. The proof must equal the
//! model, or be [`Proof::Unresolved`] when a read was cut. The copies never
//! pass the byte limit, so the pass must count each record before it copies
//! the record.

use super::super::pass::{Pass, Proof, Received, conclude};
use super::super::targets::PartitionTargets;
use super::*;
use crate::test_util::ModelProperty;
use color_eyre::Result;
use quickcheck::{Arbitrary, Gen, QuickCheck};
use std::cell::Cell;

/// The most partitions of one case.
const PARTITIONS: usize = 3;

/// The most entries of one partition log.
const ENTRIES: usize = 8;

thread_local! {
    /// The bytes that the copies of the current proof hold.
    static COPIED: Cell<usize> = const { Cell::new(0) };
}

/// One entry of a model log.
#[derive(Clone, Copy, Debug)]
enum Entry {
    /// A committed record of another writer.
    Other,
    /// A transaction marker. Only a position shows it.
    Marker,
    /// An output of the batch.
    Ours { committed: bool, compacted: bool },
}

/// The raw choices of one case. Each field shrinks on its own.
#[derive(Clone, Debug)]
struct Case {
    /// The entries of each partition log.
    logs: Vec<Vec<u8>>,
    /// Whether all outputs committed, all aborted, or each chose.
    mode: u8,
    /// The choices that interleave the partitions of each read.
    picks: Vec<u8>,
    /// The choices that order the outputs into slots.
    order: Vec<u8>,
    /// Where a timeout cuts the `read_committed` read.
    committed_cut: Option<u8>,
    /// Where a timeout cuts the `read_uncommitted` read.
    uncommitted_cut: Option<u8>,
    /// Whether the byte limit is the size of the batch, one byte less, or
    /// unbounded.
    budget: u8,
}

/// Why the model expects a proof to stop.
#[derive(Debug, PartialEq, Eq)]
enum Stop {
    /// The evidence stops the proof for this reason.
    Stopped(Reason),
    /// The records pass the byte limit.
    Oversized,
}

/// One observation of a read.
enum Event {
    Record(usize, Seen),
    Position(usize, Offset),
}

/// A record in the model log.
#[derive(Clone)]
struct Seen {
    offset: Offset,
    id: RecordId,
    raw: RawRecord,
}

/// The decoded logs of a case.
struct Logs {
    /// The partition logs. Each ends with a marker.
    partitions: Vec<Vec<Entry>>,
    /// The coordinates of each output, in slot order.
    slots: Vec<(Partition, Offset)>,
    /// The choices that interleave the partitions of each read.
    picks: Vec<u8>,
    /// Where a timeout cuts the `read_committed` read.
    committed_cut: Option<u8>,
    /// Where a timeout cuts the `read_uncommitted` read.
    uncommitted_cut: Option<u8>,
    /// The size of the records of every output.
    size: usize,
    /// The byte limit of the proof.
    max_bytes: usize,
}

#[test]
fn passes_match_the_model() {
    QuickCheck::new().quickcheck(ModelProperty(matches_model as fn(Case) -> Result<bool>));
}

/// Whether the proof of `case` equals the model, or is unresolved after a cut.
fn matches_model(case: Case) -> Result<bool> {
    let logs = Logs::from(case);
    let outputs = logs
        .slots
        .iter()
        .map(|&(partition, offset)| output(topic(), partition, offset, &ours(partition, offset)))
        .collect();
    let targets = targets(outputs, CompactDateTime::MAX)?;

    let cut = Cell::new(false);
    COPIED.set(0);
    let proof = prove(&targets, &logs, &cut);
    let expected = logs.expected();
    let matches = match (&proof, expected) {
        (Ok(Proof::Unresolved), _) => cut.get(),
        (Ok(proof), Ok(expected)) => *proof == expected,
        (Err(error), Err(expected)) => stop(error) == Some(expected),
        _ => false,
    };
    Ok(matches && COPIED.get() <= logs.max_bytes)
}

/// Why `error` stopped a proof, or `None` for another error.
fn stop(error: &OutcomeError) -> Option<Stop> {
    match error {
        OutcomeError::Stopped { reason, .. } => Some(Stop::Stopped(*reason)),
        OutcomeError::Oversized { .. } => Some(Stop::Oversized),
        _ => None,
    }
}

/// Proves the outcome from the reads of the model logs, as
/// [`read::outcome`](super::super::read) does after its offset checks. Sets
/// `cut` when a read stops at its cut.
fn prove(targets: &Arc<Targets>, logs: &Logs, cut: &Cell<bool>) -> Result<Proof, OutcomeError> {
    conclude(
        targets,
        logs.max_bytes,
        |pass| drive(pass, logs.events(targets, true), logs.committed_cut, cut),
        |pass| drive(pass, logs.events(targets, false), logs.uncommitted_cut, cut),
    )
}

/// Applies `events` to `pass` until every output has evidence. A cut stops
/// the read before event `at`, sets `cut`, and returns `None` as a timeout
/// does. A read that ends with no cut and no evidence also returns `None`,
/// which the property rejects.
fn drive<P: Pass>(
    mut pass: P,
    events: Vec<Event>,
    at: Option<u8>,
    cut: &Cell<bool>,
) -> Result<Option<P>, OutcomeError> {
    let partitions = PARTITIONS;
    let done = |pass: &P| (0..partitions).all(|index| pass.done(index));
    for (count, event) in events.into_iter().enumerate() {
        if done(&pass) {
            return Ok(Some(pass));
        }
        if at.is_some_and(|at| count >= usize::from(at)) {
            cut.set(true);
            return Ok(None);
        }
        match event {
            Event::Record(index, seen) => pass.record(index, &seen)?,
            Event::Position(index, offset) => pass.position(index, offset)?,
        }
    }
    Ok(done(&pass).then_some(pass))
}

impl Logs {
    fn from(case: Case) -> Self {
        let mode = case.mode % 3;
        let mut logs: Vec<Vec<Entry>> = case
            .logs
            .iter()
            .take(PARTITIONS)
            .map(|log| {
                log.iter()
                    .take(ENTRIES)
                    .map(|&byte| match byte % 4 {
                        0 => Entry::Other,
                        1 => Entry::Marker,
                        _ => Entry::Ours {
                            committed: match mode {
                                0 => byte & 4 != 0,
                                1 => true,
                                _ => false,
                            },
                            compacted: byte & 0b1_1000 == 0b1_1000,
                        },
                    })
                    .collect()
            })
            .collect();
        if logs.is_empty() {
            logs.push(Vec::new());
        }

        let mut open: Vec<(Partition, Offset)> = logs
            .iter()
            .enumerate()
            .flat_map(|(partition, log)| {
                log.iter().enumerate().filter_map(move |(offset, entry)| {
                    matches!(entry, Entry::Ours { .. })
                        .then_some((partition as Partition, offset as Offset))
                })
            })
            .collect();
        if open.is_empty()
            && let Some(log) = logs.first_mut()
        {
            open.push((0_i32, log.len() as Offset));
            log.push(Entry::Ours {
                committed: mode != 2,
                compacted: false,
            });
        }
        for log in &mut logs {
            log.push(Entry::Marker);
        }

        let mut slots = Vec::with_capacity(open.len());
        let mut choices = case.order.iter();
        while !open.is_empty() {
            let choice = choices
                .next()
                .map_or(0, |&choice| usize::from(choice) % open.len());
            slots.push(open.remove(choice));
        }
        let size: usize = slots
            .iter()
            .map(|&(partition, offset)| size(&seen(partition, offset, ours(partition, offset)).raw))
            .sum();
        let max_bytes = match case.budget % 3 {
            0 => size,
            1 => size.saturating_sub(1),
            _ => usize::MAX,
        };
        Self {
            partitions: logs,
            slots,
            picks: case.picks,
            committed_cut: case.committed_cut,
            uncommitted_cut: case.uncommitted_cut,
            size,
            max_bytes,
        }
    }

    /// The entry at `partition` and `offset`.
    fn entry(&self, partition: Partition, offset: Offset) -> Option<Entry> {
        let log = self.partitions.get(partition as usize)?;
        log.get(offset as usize).copied()
    }

    /// The outcome that the full reads prove.
    fn expected(&self) -> Result<Proof, Stop> {
        let entries: Vec<_> = self
            .slots
            .iter()
            .filter_map(|&(partition, offset)| self.entry(partition, offset))
            .collect();
        let visible = |entry: &Entry| {
            matches!(
                entry,
                Entry::Ours {
                    committed: true,
                    compacted: false
                }
            )
        };
        if entries.iter().all(visible) {
            return Ok(Proof::Committed);
        }
        if entries.iter().any(visible) {
            return Err(Stop::Stopped(Reason::Mixed));
        }
        if entries.iter().any(|entry| {
            matches!(
                entry,
                Entry::Ours {
                    compacted: true,
                    ..
                }
            )
        }) {
            return Err(Stop::Stopped(Reason::Missing));
        }
        if self.size > self.max_bytes {
            return Err(Stop::Oversized);
        }
        Ok(Proof::Aborted(
            self.slots
                .iter()
                .map(|&(partition, offset)| seen(partition, offset, ours(partition, offset)).raw)
                .collect(),
        ))
    }

    /// The observations of one read from the first output of each
    /// partition, interleaved by `picks`.
    fn events(&self, targets: &Targets, committed: bool) -> Vec<Event> {
        let mut queues: Vec<Vec<Event>> = targets
            .partitions()
            .iter()
            .enumerate()
            .map(|(index, partition)| self.read(index, partition, committed))
            .collect();
        for queue in &mut queues {
            queue.reverse();
        }

        let mut events = Vec::new();
        let mut choices = self.picks.iter().cycle();
        loop {
            let open: Vec<usize> = (0..queues.len())
                .filter(|&index| queues.get(index).is_some_and(|queue| !queue.is_empty()))
                .collect();
            if open.is_empty() {
                return events;
            }
            let choice = choices.next().map_or(0, |&choice| usize::from(choice));
            let index = open.get(choice % open.len()).copied().unwrap_or_default();
            if let Some(event) = queues.get_mut(index).and_then(Vec::pop) {
                events.push(event);
            }
        }
    }

    /// The observations of one read of the partition at `index`. A received
    /// record and a marker each move the position past their offset. An
    /// aborted or compacted record moves nothing.
    fn read(&self, index: usize, partition: &PartitionTargets, committed: bool) -> Vec<Event> {
        let number = partition.partition;
        let Some(log) = self.partitions.get(number as usize) else {
            return Vec::new();
        };

        let mut events = Vec::new();
        for (offset, entry) in log.iter().enumerate().skip(partition.first.offset as usize) {
            let offset = offset as Offset;
            let id = match *entry {
                Entry::Other => Some(RecordId::from(&*format!("other-{number}-{offset}"))),
                Entry::Ours {
                    committed: visible,
                    compacted: false,
                } if visible || !committed => Some(ours(number, offset)),
                Entry::Marker => None,
                Entry::Ours { .. } => continue,
            };
            if let Some(id) = id {
                events.push(Event::Record(index, seen(number, offset, id)));
            }
            events.push(Event::Position(index, offset + 1));
        }
        events
    }
}

impl Received for Seen {
    fn offset(&self) -> Offset {
        self.offset
    }

    fn id(&self) -> Option<&[u8]> {
        Some(self.id.as_str().as_bytes())
    }

    fn bytes(&self) -> Option<usize> {
        self.raw.bytes()
    }

    /// Adds the bytes of each copy to [`COPIED`].
    fn raw(&self) -> RawRecord {
        COPIED.set(COPIED.get() + size(&self.raw));
        self.raw.clone()
    }
}

impl Arbitrary for Case {
    fn arbitrary(g: &mut Gen) -> Self {
        let partitions = usize::arbitrary(g) % PARTITIONS + 1;
        let cut = |g: &mut Gen| bool::arbitrary(g).then(|| u8::arbitrary(g) % 24);
        Self {
            logs: (0..partitions)
                .map(|_| {
                    let entries = usize::arbitrary(g) % ENTRIES + 1;
                    (0..entries).map(|_| u8::arbitrary(g)).collect()
                })
                .collect(),
            mode: u8::arbitrary(g),
            picks: Vec::arbitrary(g),
            order: Vec::arbitrary(g),
            committed_cut: cut(g),
            uncommitted_cut: cut(g),
            budget: u8::arbitrary(g),
        }
    }

    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        let raw = (
            self.logs.clone(),
            self.mode,
            self.picks.clone(),
            self.order.clone(),
            self.committed_cut,
            self.uncommitted_cut,
            self.budget,
        );
        Box::new(raw.shrink().map(
            |(logs, mode, picks, order, committed_cut, uncommitted_cut, budget)| Self {
                logs,
                mode,
                picks,
                order,
                committed_cut,
                uncommitted_cut,
                budget,
            },
        ))
    }
}

/// The topic of every model partition.
fn topic() -> Topic {
    Topic::from("model")
}

/// The identity of the output at `partition` and `offset`.
fn ours(partition: Partition, offset: Offset) -> RecordId {
    RecordId::from(&*format!("ours-{partition}-{offset}"))
}

/// The bytes of the key, the value, and each header name and value of `raw`.
fn size(raw: &RawRecord) -> usize {
    let len = |bytes: &Option<Box<[u8]>>| bytes.as_ref().map_or(0, |bytes| bytes.len());
    let headers: usize = raw
        .headers
        .iter()
        .map(|(name, value)| name.len() + len(value))
        .sum();
    len(&raw.key) + len(&raw.payload) + headers
}

/// The record `id` at `partition` and `offset`. An odd offset holds a
/// tombstone with a null key.
fn seen(partition: Partition, offset: Offset, id: RecordId) -> Seen {
    let odd = offset % 2 == 1;
    let raw = RawRecord {
        topic: topic(),
        partition,
        key: (!odd).then(|| offset.to_be_bytes().into()),
        payload: (!odd).then(|| id.as_str().as_bytes().into()),
        headers: vec![("record-id".into(), Some(id.as_str().as_bytes().into()))],
    };
    Seen { offset, id, raw }
}
