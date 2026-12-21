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

/// The evidence that one read collects. `index` is the index of a partition
/// in [`Targets::partitions`].
pub(super) trait Pass {
    /// Applies a record that the read received on partition `index`.
    ///
    /// # Errors
    ///
    /// Returns [`OutcomeError::Stopped`] when the record contradicts the
    /// evidence.
    fn record(&mut self, index: usize, record: &impl Received) -> Result<(), OutcomeError>;

    /// Applies the position of the read on partition `index`: the offset of
    /// the next record that the read can receive.
    ///
    /// # Errors
    ///
    /// Returns [`OutcomeError::Stopped`] when the position contradicts the
    /// evidence.
    fn position(&mut self, index: usize, position: Offset) -> Result<(), OutcomeError>;

    /// Whether each output on partition `index` has evidence.
    fn done(&self, index: usize) -> bool;
}

/// What the `read_committed` evidence shows for every output.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Verdict {
    /// The exact record of each output is visible at its offset.
    Found,
    /// The read passed each offset with no visible record there.
    Skipped,
}

/// What the reads of one proof show, before the proof releases its permit.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Proof {
    /// Every output is visible.
    Committed,
    /// Every output aborted. It holds the record of each output, in slot
    /// order.
    Aborted(Vec<RawRecord>),
    /// The evidence is not complete.
    Unresolved,
}

/// The `read_committed` pass. A record at a saved offset proves the output
/// visible. A record or a position beyond a saved offset proves that the
/// read passed it. Every output must get the same verdict.
pub(super) struct Committed {
    cursors: Cursors,
    verdict: Option<Verdict>,
}

/// The `read_uncommitted` pass, which follows [`Verdict::Skipped`]. It
/// requires the exact record at each saved offset, and keeps the record in
/// the slot of its output.
///
/// The copies never exceed `max_bytes` in total. The pass counts each record
/// before it copies the record, so a batch over the limit allocates no more
/// than the limit.
pub(super) struct Uncommitted {
    cursors: Cursors,
    records: Vec<Option<RawRecord>>,
    copied: usize,
    max_bytes: usize,
}

/// One cursor for each partition of a batch.
struct Cursors {
    targets: Arc<Targets>,
    next: Vec<usize>,
}

impl Committed {
    /// A pass with no evidence.
    fn new(targets: Arc<Targets>) -> Self {
        Self {
            cursors: Cursors::new(targets),
            verdict: None,
        }
    }

    /// Records `verdict` for `target`.
    fn judge(&mut self, target: &Target, verdict: Verdict) -> Result<(), OutcomeError> {
        if self.verdict.is_some_and(|earlier| earlier != verdict) {
            return Err(self.cursors.stop(Reason::Mixed, target));
        }
        self.verdict = Some(verdict);
        Ok(())
    }

    /// Records [`Verdict::Skipped`] for each open output below `offset`.
    fn skip_below(&mut self, index: usize, offset: Offset) -> Result<(), OutcomeError> {
        while let Some(target) = self.cursors.take(index, |at| at < offset) {
            self.judge(&target, Verdict::Skipped)?;
        }
        Ok(())
    }
}

impl Pass for Committed {
    fn record(&mut self, index: usize, record: &impl Received) -> Result<(), OutcomeError> {
        let offset = record.offset();
        self.skip_below(index, offset)?;
        while let Some(target) = self.cursors.take(index, |at| at == offset) {
            if fingerprint(record.id()) != Some(target.record) {
                return Err(self.cursors.stop(Reason::Mismatch, &target));
            }
            self.judge(&target, Verdict::Found)?;
        }
        Ok(())
    }

    fn position(&mut self, index: usize, position: Offset) -> Result<(), OutcomeError> {
        self.skip_below(index, position)
    }

    fn done(&self, index: usize) -> bool {
        self.cursors.done(index)
    }
}

impl Uncommitted {
    /// A pass with no records, which copies at most `max_bytes`.
    fn new(targets: Arc<Targets>, max_bytes: usize) -> Self {
        let records = vec![None; targets.slots()];
        Self {
            cursors: Cursors::new(targets),
            records,
            copied: 0,
            max_bytes,
        }
    }

    /// Fails at the first open output below `offset`. The read passed it, so
    /// the log has no record there.
    fn missing_below(&mut self, index: usize, offset: Offset) -> Result<(), OutcomeError> {
        match self.cursors.take(index, |at| at < offset) {
            Some(target) => Err(self.cursors.stop(Reason::Missing, &target)),
            None => Ok(()),
        }
    }
}

impl Pass for Uncommitted {
    fn record(&mut self, index: usize, record: &impl Received) -> Result<(), OutcomeError> {
        let offset = record.offset();
        self.missing_below(index, offset)?;
        while let Some(target) = self.cursors.take(index, |at| at == offset) {
            if fingerprint(record.id()) != Some(target.record) {
                return Err(self.cursors.stop(Reason::Mismatch, &target));
            }
            let copied = record
                .bytes()
                .and_then(|bytes| self.copied.checked_add(bytes));
            self.copied = match copied {
                Some(copied) if copied <= self.max_bytes => copied,
                _ => return Err(self.cursors.oversized(&target, self.max_bytes)),
            };
            if let Some(slot) = self.records.get_mut(target.slot) {
                *slot = Some(record.raw());
            }
        }
        Ok(())
    }

    fn position(&mut self, index: usize, position: Offset) -> Result<(), OutcomeError> {
        self.missing_below(index, position)
    }

    fn done(&self, index: usize) -> bool {
        self.cursors.done(index)
    }
}

impl Cursors {
    fn new(targets: Arc<Targets>) -> Self {
        let next = vec![0; targets.partitions().len()];
        Self { targets, next }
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
    fn done(&self, index: usize) -> bool {
        match (self.next.get(index), self.targets.partitions().get(index)) {
            (Some(&next), Some(partition)) => next >= partition.targets.len(),
            _ => true,
        }
    }

    /// The error that stops the proof for `reason` at `target`.
    fn stop(&self, reason: Reason, target: &Target) -> OutcomeError {
        self.targets.stop(reason, target.at)
    }

    /// The error for records that pass `max_bytes` at `target`.
    fn oversized(&self, target: &Target, max_bytes: usize) -> OutcomeError {
        self.targets.oversized(target.at, max_bytes)
    }
}

/// Concludes the outcome of `targets` from its reads. `committed` reads the
/// `read_committed` log into a pass. `uncommitted` reads the
/// `read_uncommitted` log, and runs only after every output was skipped. It
/// copies at most `max_bytes` of raw records. Each read returns `None` when
/// its deadline passes first.
///
/// # Errors
///
/// Returns the error of a read, or [`OutcomeError::Stopped`] when the
/// evidence contradicts itself.
pub(super) fn conclude(
    targets: &Arc<Targets>,
    max_bytes: usize,
    committed: impl FnOnce(Committed) -> Result<Option<Committed>, OutcomeError>,
    uncommitted: impl FnOnce(Uncommitted) -> Result<Option<Uncommitted>, OutcomeError>,
) -> Result<Proof, OutcomeError> {
    let verdict = committed(Committed::new(Arc::clone(targets)))?.and_then(|pass| pass.verdict);
    Ok(match verdict {
        Some(Verdict::Found) => Proof::Committed,
        Some(Verdict::Skipped) => uncommitted(Uncommitted::new(Arc::clone(targets), max_bytes))?
            .and_then(|pass| pass.records.into_iter().collect())
            .map_or(Proof::Unresolved, Proof::Aborted),
        None => Proof::Unresolved,
    })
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
