//! What the reads of the saved offsets prove.
//!
//! A read observes records and positions on each partition. A pass turns each
//! observation into evidence for the outputs that it reaches. A pass holds a
//! cursor for each partition: the outputs below the cursor have evidence, and
//! the outputs at and above it have none yet. [`conclude`] turns the passes
//! into a [`Proof`]. This code does no I/O, so a test can drive it with any
//! sequence of observations.

use super::targets::{Target, Targets};
use super::{OutcomeError, RawRecord, Reason};
use crate::Offset;
use crate::decision::RecordFingerprint;
use crate::record::RecordId;
use std::str::from_utf8;

/// A record that a read received.
pub(super) trait Received {
    /// The offset of the record.
    fn offset(&self) -> Offset;

    /// The value of the `record-id` header of the record.
    fn id(&self) -> Option<&[u8]>;

    /// The bytes that [`Self::raw`] copies, as [`record_bytes`] counts them.
    fn bytes(&self) -> Option<usize>;

    /// The record as the broker stores it.
    fn raw(&self) -> RawRecord;
}

/// What the reads of one proof show, before the proof releases its permit.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Proof {
    /// All surviving outputs are visible.
    Committed,
    /// No output is visible. Keep the surviving records and their original slots.
    Replay(Vec<RawRecord>, Vec<usize>),
    /// The evidence is not complete.
    Unresolved,
}

/// A proof reads visible records first. Only a gap needs the full log.
enum Scan<'a> {
    Visible(&'a mut [bool]),
    Verify(&'a [bool]),
    Replay {
        records: &'a mut [Option<RawRecord>],
        remaining: usize,
        limit: usize,
    },
}

pub(super) struct Pass<'a> {
    targets: &'a Targets,
    next: &'a mut [usize],
    scan: Scan<'a>,
}

impl Pass<'_> {
    /// A record at a saved offset must match the exact identity.
    pub(super) fn record(
        &mut self,
        index: usize,
        record: &impl Received,
    ) -> Result<(), OutcomeError> {
        let offset = record.offset();
        self.position(index, offset);
        let Some(target) = self.take(index, |at| at == offset) else {
            return Ok(());
        };
        if fingerprint(record.id()) != Some(target.record) {
            return Err(self.targets.stop(Reason::Mismatch, target.at));
        }
        match &mut self.scan {
            Scan::Visible(seen) => seen[target.slot] = true,
            Scan::Verify(seen) => {
                if !seen[target.slot] {
                    return Err(self.targets.stop(Reason::Mixed, target.at));
                }
            }
            Scan::Replay {
                records,
                remaining,
                limit,
            } => {
                *remaining = record
                    .bytes()
                    .and_then(|bytes| remaining.checked_sub(bytes))
                    .ok_or_else(|| self.targets.oversized(target.at, *limit))?;
                records[target.slot] = Some(record.raw());
            }
        }
        Ok(())
    }

    /// A gap in both reads proves loss. A gap in the first read alone
    /// can also mean that Kafka aborted the transaction.
    pub(super) fn position(&mut self, index: usize, position: Offset) {
        while let Some(target) = self.take(index, |at| at < position) {
            match &self.scan {
                Scan::Visible(_) => {}
                Scan::Verify(seen) if seen[target.slot] => {}
                _ => {
                    tracing::error!(at = %target.at, "Kafka removed this output. Prosody skips the send.");
                }
            }
        }
    }

    /// Takes the next open output on partition `index` when `accept` holds
    /// for its offset.
    fn take(&mut self, index: usize, accept: impl Fn(Offset) -> bool) -> Option<Target> {
        let next = self.next.get_mut(index)?;
        let target = *self.targets.partitions().get(index)?.targets.get(*next)?;
        accept(target.at.offset).then(|| {
            *next += 1;
            target
        })
    }

    /// Whether partition `index` has no open output.
    pub(super) fn done(&self, index: usize) -> bool {
        match (self.next.get(index), self.targets.partitions().get(index)) {
            (Some(&next), Some(partition)) => next >= partition.targets.len(),
            _ => true,
        }
    }
}

/// Read the full log only for a gap. If any output is visible, check
/// the gaps for contradictory evidence without copying any records.
///
/// # Errors
///
/// Returns the error of a read, or [`OutcomeError::Stopped`] when the
/// evidence contradicts itself.
pub(super) fn conclude(
    targets: &Targets,
    max_bytes: usize,
    committed: impl FnOnce(&mut Pass<'_>) -> Result<bool, OutcomeError>,
    uncommitted: impl FnOnce(&mut Pass<'_>) -> Result<bool, OutcomeError>,
) -> Result<Proof, OutcomeError> {
    let mut next = vec![0; targets.partitions().len()];
    let mut seen = vec![false; targets.slots()];
    if !committed(&mut Pass {
        targets,
        next: &mut next,
        scan: Scan::Visible(&mut seen),
    })? {
        return Ok(Proof::Unresolved);
    }
    if seen.iter().all(|&visible| visible) {
        return Ok(Proof::Committed);
    }
    next.fill(0);
    let mut raw;
    let scan = if seen.iter().any(|&visible| visible) {
        raw = Vec::new();
        Scan::Verify(&seen)
    } else {
        raw = vec![None; targets.slots()];
        Scan::Replay {
            records: &mut raw,
            remaining: max_bytes,
            limit: max_bytes,
        }
    };
    if !uncommitted(&mut Pass {
        targets,
        next: &mut next,
        scan,
    })? {
        return Ok(Proof::Unresolved);
    }
    if raw.is_empty() {
        return Ok(Proof::Committed);
    }
    let mut slots = Vec::with_capacity(raw.len());
    let mut records = Vec::with_capacity(raw.len());
    for (slot, record) in raw.into_iter().enumerate() {
        if let Some(record) = record {
            slots.push(slot);
            records.push(record);
        }
    }
    Ok(Proof::Replay(records, slots))
}

/// The bytes of a record, as [`Budget`](crate::decision::limits::Budget)
/// counts them: its key, its value, and the name and value of each header.
/// A null key or value counts zero bytes. Returns `None` when the sum
/// overflows.
pub(super) fn record_bytes<'a>(
    key: Option<&[u8]>,
    payload: Option<&[u8]>,
    headers: impl IntoIterator<Item = (&'a str, Option<&'a [u8]>)>,
) -> Option<usize> {
    let len = |bytes: Option<&[u8]>| bytes.map_or(0, <[u8]>::len);
    headers
        .into_iter()
        .try_fold(len(key).checked_add(len(payload))?, |sum, (name, value)| {
            sum.checked_add(name.len())?.checked_add(len(value))
        })
}

/// The fingerprint of the identity in a `record-id` header value.
fn fingerprint(id: Option<&[u8]>) -> Option<RecordFingerprint> {
    match from_utf8(id?) {
        Ok(text) => Some(RecordFingerprint::from(&RecordId::from(text))),
        Err(_) => None,
    }
}
