//! The frozen wire format of a [`Decision`].
//!
//! The first byte selects the format. Format 1 uses big-endian fixed-width
//! fields and `u32` counts and lengths:
//!
//! ```text
//! [format: u8 = 1][batch: 16][deadline: u32][version_len: u32][version]
//! [destination_count: u32]
//!   destination_count × [topic_id: 16][name_len: u32][name]
//! [run_count: u32]
//!   run_count × [key_len: u32][key] [source] [stage]
//!               [output_count: u32]
//!               output_count × [destination: u32][partition: i32]
//!                              [offset: i64][fingerprint: 16]
//! source: [0][head: 16][later_count: u32][later_count × 16]
//!       | [1][timer] then [0] | [1][dedup: 16] | [2][timer]
//! timer:  [timer_type: i8][time: u32][tag: i32]
//! stage:  [0]
//!       | [1][stage: 16][count: u32] count × [state_type: i8][name_len: u32][name]
//! ```
//!
//! Text is UTF-8. An output names its destination by its index in the
//! destination list. The list holds each distinct destination once, in the
//! order of first use. The encoder never writes empty bytes, because empty
//! bytes mean an idle segment.

use super::limits::{DECISION_BYTES, DESTINATIONS, TRANSACTION};
use super::{
    BatchId, Decision, Destination, Output, RecordFingerprint, Run, Source, Stage, TopicId,
};
use crate::Topic;
use crate::error::{ClassifyError, ErrorCategory};
use crate::state::marker::{LaterIds, StageId};
use crate::state::session::sealed::{MessageMarker, Reload};
use crate::state::{StateName, StateType, TimerEventRef};
use crate::timers::TimerType;
use crate::timers::datetime::CompactDateTime;
use bytes::{Buf, BufMut, Bytes, BytesMut, TryGetError};
use smallvec::SmallVec;
use std::str::from_utf8;
use std::sync::Arc;
use thiserror::Error;
use uuid::Uuid;

/// The format byte that this codec writes.
const FORMAT: u8 = 1;
/// The width of an id, a fingerprint, or a stage id.
const ID: usize = 16;
/// The width of a count or a length.
const LEN: usize = 4;
/// The width of a timer identity.
const TIMER: usize = 1 + 4 + 4;
/// The width of an output.
const OUTPUT: usize = LEN + 4 + 8 + ID;
/// The width of the fixed fields of a decision: the format, batch, deadline,
/// version length, destination count, and run count.
const HEADER: usize = 1 + ID + 4 + LEN + LEN + LEN;

/// The distinct destinations of a decision, in the order of first use.
pub(crate) type Destinations = SmallVec<[Destination; 4]>;

impl Decision {
    /// Encodes the decision in the current format. It checks the limits
    /// before it allocates, and it allocates once, at the exact size.
    ///
    /// # Errors
    ///
    /// Returns [`EncodeError`] when the decision exceeds a limit.
    pub(crate) fn encode(&self) -> Result<Bytes, EncodeError> {
        let destinations = self.destinations();
        if destinations.len() > DESTINATIONS {
            return Err(EncodeError::Destinations(destinations.len()));
        }
        let records = self.runs.iter().map(|run| run.outputs.len()).sum();
        if records > TRANSACTION.records {
            return Err(EncodeError::Records(records));
        }
        let size = self.size(&destinations);
        if size > DECISION_BYTES {
            return Err(EncodeError::Bytes(size));
        }

        // Each count and length is less than the size, so it fits a `u32`.
        let mut buf = BytesMut::with_capacity(size);
        buf.put_u8(FORMAT);
        buf.put_u128(self.batch.0.as_u128());
        buf.put_u32(self.deadline.epoch_seconds());
        put_text(&mut buf, &self.version);

        buf.put_u32(destinations.len() as u32);
        for destination in &destinations {
            buf.put_u128(destination.id.0.as_u128());
            put_text(&mut buf, &destination.name);
        }

        buf.put_u32(self.runs.len() as u32);
        for run in &self.runs {
            put_text(&mut buf, &run.key);
            put_source(&mut buf, &run.source);
            put_stage(&mut buf, &run.stage);
            buf.put_u32(run.outputs.len() as u32);
            for output in &run.outputs {
                // The list holds the destination of every output, so the
                // search always finds it.
                let index = destinations
                    .iter()
                    .position(|destination| *destination == output.destination)
                    .unwrap_or_default();
                buf.put_u32(index as u32);
                buf.put_i32(output.partition);
                buf.put_i64(output.offset);
                buf.put_u128(output.record.0);
            }
        }
        Ok(buf.freeze())
    }

    /// Decodes a decision. It accepts only the current format.
    ///
    /// # Errors
    ///
    /// Returns [`DecodeError::Unsupported`] for another format, and another
    /// [`DecodeError`] for corrupt bytes.
    pub(crate) fn decode(mut bytes: Bytes) -> Result<Self, DecodeError> {
        let buf = &mut bytes;
        let format = buf.try_get_u8()?;
        if format != FORMAT {
            return Err(DecodeError::Unsupported(format));
        }

        let batch = BatchId(take_uuid(buf)?);
        let deadline = CompactDateTime::from(buf.try_get_u32()?);
        let version = take_text(buf)?;

        let count = take_count(buf, ID + LEN)?;
        let mut destinations = Vec::with_capacity(count);
        for _ in 0..count {
            let id = TopicId(take_uuid(buf)?);
            let name = Topic::from(&*take_text(buf)?);
            destinations.push(Destination { name, id });
        }

        let count = take_count(buf, LEN + 1 + 1 + LEN)?;
        let mut runs = Vec::with_capacity(count);
        for _ in 0..count {
            let key = take_text(buf)?;
            let source = take_source(buf)?;
            let stage = take_stage(buf)?;
            let count = take_count(buf, OUTPUT)?;
            let mut outputs = Vec::with_capacity(count);
            for _ in 0..count {
                let index = buf.try_get_u32()?;
                let destination = *destinations
                    .get(index as usize)
                    .ok_or(DecodeError::Destination(index))?;
                outputs.push(Output {
                    destination,
                    partition: buf.try_get_i32()?,
                    offset: buf.try_get_i64()?,
                    record: RecordFingerprint(buf.try_get_u128()?),
                });
            }
            runs.push(Run {
                key,
                source,
                stage,
                outputs,
            });
        }

        if buf.has_remaining() {
            return Err(DecodeError::Trailing(buf.remaining()));
        }
        Ok(Self {
            batch,
            version,
            deadline,
            runs,
        })
    }

    /// The distinct destinations of the outputs, in the order of first use.
    pub(crate) fn destinations(&self) -> Destinations {
        let mut destinations = Destinations::new();
        for output in self.runs.iter().flat_map(|run| &run.outputs) {
            if !destinations.contains(&output.destination) {
                destinations.push(output.destination);
            }
        }
        destinations
    }

    /// The exact size of the encoding, in bytes. Batch formation compares it
    /// with [`DECISION_BYTES`] before it adds a run.
    pub(crate) fn encoded_len(&self) -> usize {
        self.size(&self.destinations())
    }

    /// The exact size of the encoding with `destinations`.
    fn size(&self, destinations: &[Destination]) -> usize {
        let destinations: usize = destinations.iter().map(Destination::encoded_len).sum();
        let runs: usize = self.runs.iter().map(Run::encoded_len).sum();
        HEADER + self.version.len() + destinations + runs
    }
}

impl Destination {
    /// The size of the destination in an encoding, in bytes.
    pub(crate) fn encoded_len(&self) -> usize {
        ID + LEN + self.name.len()
    }
}

impl Run {
    /// The size of the run in an encoding, in bytes. A new destination of the
    /// run adds [`Destination::encoded_len`].
    pub(crate) fn encoded_len(&self) -> usize {
        let source = match &self.source {
            Source::Messages { later, .. } => 1 + ID + LEN + ID * later.len(),
            Source::Timer { reload, .. } => {
                let reload = match reload {
                    None => 0,
                    Some(Reload::Message(_)) => ID,
                    Some(Reload::Timer(_)) => TIMER,
                };
                1 + TIMER + 1 + reload
            }
        };
        let stage = match &self.stage {
            Stage::Clean => 1,
            Stage::Staged { collections, .. } => {
                let names: usize = collections
                    .iter()
                    .map(|(_, name)| 1 + LEN + name.as_str().len())
                    .sum();
                1 + ID + LEN + names
            }
        };
        LEN + self.key.len() + source + stage + LEN + OUTPUT * self.outputs.len()
    }
}

/// Writes the source of a run.
fn put_source(buf: &mut BytesMut, source: &Source) {
    match source {
        Source::Messages { head, later } => {
            buf.put_u8(0);
            buf.put_u128(head.into_uuid().as_u128());
            buf.put_u32(later.len() as u32);
            buf.put_slice(later.as_bytes());
        }
        Source::Timer { fired, reload } => {
            buf.put_u8(1);
            put_timer(buf, fired);
            match reload {
                None => buf.put_u8(0),
                Some(Reload::Message(marker)) => {
                    buf.put_u8(1);
                    buf.put_u128(marker.into_uuid().as_u128());
                }
                Some(Reload::Timer(timer)) => {
                    buf.put_u8(2);
                    put_timer(buf, timer);
                }
            }
        }
    }
}

/// Writes the keyed state of a run.
fn put_stage(buf: &mut BytesMut, stage: &Stage) {
    match stage {
        Stage::Clean => buf.put_u8(0),
        Stage::Staged { id, collections } => {
            buf.put_u8(1);
            buf.put_u128(id.as_uuid().as_u128());
            buf.put_u32(collections.len() as u32);
            for (state_type, name) in collections.iter() {
                buf.put_i8(i8::from(*state_type));
                put_text(buf, name.as_str());
            }
        }
    }
}

fn put_timer(buf: &mut BytesMut, timer: &TimerEventRef) {
    buf.put_i8(i8::from(timer.timer_type));
    buf.put_u32(timer.time.epoch_seconds());
    buf.put_i32(timer.tag);
}

fn put_text(buf: &mut BytesMut, text: &str) {
    buf.put_u32(text.len() as u32);
    buf.put_slice(text.as_bytes());
}

fn take_source(buf: &mut Bytes) -> Result<Source, DecodeError> {
    match buf.try_get_u8()? {
        0 => {
            let head = MessageMarker::new(take_uuid(buf)?);
            let count = take_count(buf, ID)?;
            // The count check keeps the length a multiple of 16 within the
            // remaining bytes, so the conversion cannot fail.
            let later =
                LaterIds::try_from(take(buf, ID * count)?).map_err(|_| DecodeError::Truncated)?;
            Ok(Source::Messages { head, later })
        }
        1 => {
            let fired = take_timer(buf)?;
            let reload = match buf.try_get_u8()? {
                0 => None,
                1 => Some(Reload::Message(MessageMarker::new(take_uuid(buf)?))),
                2 => Some(Reload::Timer(take_timer(buf)?)),
                tag => return Err(DecodeError::Tag("reload", tag)),
            };
            Ok(Source::Timer { fired, reload })
        }
        tag => Err(DecodeError::Tag("source", tag)),
    }
}

fn take_stage(buf: &mut Bytes) -> Result<Stage, DecodeError> {
    match buf.try_get_u8()? {
        0 => Ok(Stage::Clean),
        1 => {
            let id = StageId::from_uuid(take_uuid(buf)?);
            let count = take_count(buf, 1 + LEN)?;
            let mut collections = Vec::with_capacity(count);
            for _ in 0..count {
                let raw = buf.try_get_i8()?;
                let state_type = StateType::try_from(raw)
                    .map_err(|_| DecodeError::Tag("state type", raw.cast_unsigned()))?;
                let name = StateName::try_new(take_text(buf)?).map_err(|_| DecodeError::Name)?;
                collections.push((state_type, name));
            }
            Ok(Stage::Staged {
                id,
                collections: collections.into(),
            })
        }
        tag => Err(DecodeError::Tag("stage", tag)),
    }
}

fn take_timer(buf: &mut Bytes) -> Result<TimerEventRef, DecodeError> {
    let raw = buf.try_get_i8()?;
    let timer_type = TimerType::try_from(raw)
        .map_err(|_| DecodeError::Tag("timer type", raw.cast_unsigned()))?;
    let time = CompactDateTime::from(buf.try_get_u32()?);
    Ok(TimerEventRef::new(timer_type, time, buf.try_get_i32()?))
}

fn take_uuid(buf: &mut Bytes) -> Result<Uuid, DecodeError> {
    Ok(Uuid::from_u128(buf.try_get_u128()?))
}

fn take_text(buf: &mut Bytes) -> Result<Arc<str>, DecodeError> {
    let len = buf.try_get_u32()? as usize;
    let text = take(buf, len)?;
    from_utf8(&text)
        .map(Arc::from)
        .map_err(|_| DecodeError::Text)
}

/// Reads a count of items that take at least `width` bytes each. A count that
/// the remaining bytes cannot hold is truncated, so a corrupt count never
/// sizes an allocation.
fn take_count(buf: &mut Bytes, width: usize) -> Result<usize, DecodeError> {
    let count = buf.try_get_u32()? as usize;
    if count.saturating_mul(width) > buf.remaining() {
        return Err(DecodeError::Truncated);
    }
    Ok(count)
}

/// Splits off the next `len` bytes without a copy.
fn take(buf: &mut Bytes, len: usize) -> Result<Bytes, DecodeError> {
    if len > buf.remaining() {
        return Err(DecodeError::Truncated);
    }
    Ok(buf.split_to(len))
}

/// A decision that exceeds a batch limit. Each variant holds the count of
/// the decision.
#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
pub(crate) enum EncodeError {
    /// The encoding exceeds [`DECISION_BYTES`].
    #[error("a batch decision needs {0} bytes, more than the limit of {DECISION_BYTES}")]
    Bytes(usize),
    /// The outputs exceed the records of a [`TRANSACTION`].
    #[error("a batch has {0} outputs, more than the limit of {max}", max = TRANSACTION.records)]
    Records(usize),
    /// The distinct destinations exceed [`DESTINATIONS`].
    #[error("a batch sends to {0} topics, more than the limit of {DESTINATIONS}")]
    Destinations(usize),
}

/// Stored bytes that are not a decision of the current format.
#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
pub(crate) enum DecodeError {
    /// A later release wrote the decision in a format that this release
    /// cannot read.
    #[error("the batch decision has format {0}, which this release cannot read")]
    Unsupported(u8),
    /// The bytes end inside a field.
    #[error("the batch decision is truncated")]
    Truncated,
    /// Bytes remain after the last field.
    #[error("the batch decision has {0} bytes after its last field")]
    Trailing(usize),
    /// A field has an unknown discriminant.
    #[error("the batch decision has an unknown {0} discriminant {1}")]
    Tag(&'static str, u8),
    /// An output names a destination that the list does not hold.
    #[error("a batch decision output names destination {0}, which does not exist")]
    Destination(u32),
    /// A text field is not UTF-8.
    #[error("a batch decision text field is not UTF-8")]
    Text,
    /// A collection name is empty.
    #[error("a batch decision collection name is empty")]
    Name,
}

impl ClassifyError for EncodeError {
    /// A batch over a limit stays over it, so a retry cannot fix it.
    fn classify_error(&self) -> ErrorCategory {
        ErrorCategory::Permanent
    }
}

impl ClassifyError for DecodeError {
    /// Corrupt bytes are permanent. An unsupported format is terminal: this
    /// release must not own the segment, and an owner of a later release can
    /// recover it.
    fn classify_error(&self) -> ErrorCategory {
        match self {
            Self::Unsupported(_) => ErrorCategory::Terminal,
            Self::Truncated
            | Self::Trailing(_)
            | Self::Tag(..)
            | Self::Destination(_)
            | Self::Text
            | Self::Name => ErrorCategory::Permanent,
        }
    }
}

impl From<TryGetError> for DecodeError {
    fn from(_: TryGetError) -> Self {
        Self::Truncated
    }
}
