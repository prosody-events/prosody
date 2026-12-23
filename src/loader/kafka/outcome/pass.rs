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
use parking_lot::Mutex;
use std::mem::take;
use std::str::from_utf8;
use std::sync::Arc;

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
}

/// Only the replay pass can copy records. It charges the budget first.
enum Scan {
    Visible(Vec<bool>),
    Verify(Vec<bool>),
    Replay {
        records: Vec<Option<RawRecord>>,
        remaining: usize,
        limit: usize,
    },
}

pub(super) struct Pass {
    targets: Arc<Targets>,
    next: Vec<usize>,
    scan: Scan,
}

impl Pass {
    pub(super) fn visible(&self) -> bool {
        matches!(self.scan, Scan::Visible(_))
    }

    /// Prepare the second pass only if Kafka skipped at least one output.
    fn needs_full_log(&mut self, max_bytes: usize) -> Result<bool, OutcomeError> {
        let Scan::Visible(seen) = &mut self.scan else {
            return Err(OutcomeError::Closed);
        };
        if seen.iter().all(|&visible| visible) {
            return Ok(false);
        }
        self.scan = if seen.iter().any(|&visible| visible) {
            Scan::Verify(take(seen))
        } else {
            Scan::Replay {
                records: vec![None; self.targets.slots()],
                remaining: max_bytes,
                limit: max_bytes,
            }
        };
        self.next.fill(0);
        Ok(true)
    }

    fn target(&self, index: usize) -> Option<Target> {
        let partition = self.targets.partitions().get(index)?;
        partition.targets.get(*self.next.get(index)?).copied()
    }

    pub(super) fn next(&self, index: usize) -> Option<Offset> {
        Some(self.target(index)?.at.offset)
    }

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
        let target = self.target(index)?;
        let next = self.next.get_mut(index)?;
        accept(target.at.offset).then(|| {
            *next += 1;
            target
        })
    }
}

/// A visible output proves a commit. Check gaps against the full log.
/// Keep the surviving records in their original order for a replay.
pub(super) async fn conclude<F: Future<Output = Result<(), OutcomeError>>>(
    targets: &Arc<Targets>,
    max_bytes: usize,
    read: impl Fn(Arc<Mutex<Pass>>) -> F,
) -> Result<Proof, OutcomeError> {
    let pass = Arc::new(Mutex::new(Pass {
        targets: targets.clone(),
        next: vec![0; targets.partitions().len()],
        scan: Scan::Visible(vec![false; targets.slots()]),
    }));
    read(pass.clone()).await?;
    if !pass.lock().needs_full_log(max_bytes)? {
        return Ok(Proof::Committed);
    }
    read(pass.clone()).await?;
    let mut pass = pass.lock();
    let Scan::Replay { records: raw, .. } = &mut pass.scan else {
        return Ok(Proof::Committed);
    };
    let mut slots = Vec::with_capacity(raw.len());
    let mut records = Vec::with_capacity(raw.len());
    for (slot, record) in raw.drain(..).enumerate() {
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
