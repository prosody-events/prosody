//! The frozen wire format of a [`Decision`].
//!
//! The first byte selects the format. Format 2 uses big-endian fixed-width
//! fields and `u32` counts and lengths:
//!
//! ```text
//! [format: u8 = 2][batch: 16][deadline: u32][version_len: u32][version]
//! [destination_count: u32]
//!   destination_count × [topic_id: 16][name_len: u32][name]
//! [run_count: u32]
//!   run_count × [key_len: u32][key] [source] [stage]
//!               [output_count: u32]
//!               output_count × [destination: u32][partition: i32]
//!                              [offset: i64][fingerprint: 16]
//! source: [0][completed_count: u32][completed_count × dedup: 16]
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

use super::check::{
    InvalidDecision, check, check_bytes, check_destinations, check_records, check_runs,
};
use super::limits::Limits;
use super::{
    BatchId, Decision, Destination, Output, RecordFingerprint, Run, Source, Stage, TopicId,
};
use crate::Topic;
use crate::error::{ClassifyError, ErrorCategory};
use crate::state::marker::StageId;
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
const FORMAT: u8 = 2;
/// The width of an id, a fingerprint, or a stage id.
const ID: usize = 16;
/// The width of a count or a length.
const LEN: usize = 4;
/// The width of a timer identity.
const TIMER: usize = 1 + 4 + 4;
/// The width of an output: a pointer to one record. Its offset has a fixed
/// width, so a new offset never changes the size.
pub(super) const OUTPUT: usize = LEN + 4 + 8 + ID;
/// The width of the fixed fields of a decision: the format, batch, deadline,
/// version length, destination count, and run count.
const HEADER: usize = 1 + ID + 4 + LEN + LEN + LEN;

/// The distinct destinations of a decision, in the order of first use.
pub(crate) type Destinations = SmallVec<[Destination; 4]>;

impl Decision {
    /// A decision of `runs`, which batch `batch` publishes. `version` is the
    /// dedup version of the dedup ids of the runs, and `deadline` is the
    /// recovery deadline of the first decision of the batch. `limits` are the
    /// limits of the client.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidDecision`] when the decision exceeds a limit or
    /// breaks an invariant.
    pub(crate) fn new(
        batch: BatchId,
        version: Arc<str>,
        deadline: CompactDateTime,
        runs: Vec<Run>,
        limits: Limits,
    ) -> Result<Self, InvalidDecision> {
        let decision = Self {
            batch,
            version,
            deadline,
            runs,
        };
        check(&decision, limits)?;
        Ok(decision)
    }

    /// The identity of the batch.
    pub(crate) fn batch(&self) -> BatchId {
        self.batch
    }

    /// The dedup version that derived the dedup ids of the runs.
    pub(crate) fn version(&self) -> &Arc<str> {
        &self.version
    }

    /// The recovery deadline of the first decision of the batch.
    pub(crate) fn deadline(&self) -> CompactDateTime {
        self.deadline
    }

    /// The runs of the batch, in their saved order.
    pub(crate) fn runs(&self) -> &[Run] {
        &self.runs
    }

    /// Encodes the decision in the current format. It allocates once, at the
    /// exact size. [`Decision::new`] checked the limits, so the encoding
    /// always fits them.
    pub(crate) fn encode(&self) -> Bytes {
        let destinations = self.destinations();
        let size = self.size(&destinations);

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
        buf.freeze()
    }

    /// Decodes a decision under `limits`, the limits of the client. It accepts
    /// only the current format, in the exact bytes that [`Self::encode`]
    /// writes. It checks each limit before it allocates, and then the
    /// invariants of [`Decision::new`]. A decision that a client with larger
    /// limits wrote can exceed `limits`, and then it does not decode.
    ///
    /// # Errors
    ///
    /// Returns [`DecodeError::Unsupported`] for a later format, and another
    /// [`DecodeError`] for corrupt bytes.
    pub(crate) fn decode(mut bytes: Bytes, limits: Limits) -> Result<Self, DecodeError> {
        check_bytes(bytes.len(), limits)?;
        let buf = &mut bytes;
        let format = buf.try_get_u8()?;
        if format > FORMAT {
            return Err(DecodeError::Unsupported(format));
        }
        if format < FORMAT {
            return Err(DecodeError::Unknown(format));
        }

        let batch = BatchId(take_uuid(buf)?);
        let deadline = CompactDateTime::from(buf.try_get_u32()?);
        let version = take_text(buf)?;

        let count = take_count(buf, ID + LEN)?;
        check_destinations(count)?;
        let mut destinations = Destinations::with_capacity(count);
        for _ in 0..count {
            let id = TopicId(take_uuid(buf)?);
            let name = Topic::from(&*take_text(buf)?);
            destinations.push(Destination { name, id });
        }

        // The smallest run has an empty key, an empty list of completed
        // calls, a clean stage, and one output.
        let count = take_count(buf, LEN + 1 + LEN + 1 + LEN + OUTPUT)?;
        check_runs(count)?;
        let mut runs = Vec::with_capacity(count);
        let mut records = 0;
        for _ in 0..count {
            let key = take_text(buf)?;
            let source = take_source(buf)?;
            let stage = take_stage(buf)?;
            let count = take_count(buf, OUTPUT)?;
            records += count;
            check_records(records, limits)?;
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
        let decision = Self {
            batch,
            version,
            deadline,
            runs,
        };
        if decision.destinations() != destinations {
            return Err(DecodeError::DestinationList);
        }
        check(&decision, limits)?;
        Ok(decision)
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

    /// The exact size of the encoding with `destinations`.
    pub(super) fn size(&self, destinations: &[Destination]) -> usize {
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
            Source::Messages(completed) => 1 + LEN + ID * completed.len(),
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
        Source::Messages(completed) => {
            buf.put_u8(0);
            buf.put_u32(completed.len() as u32);
            for marker in completed {
                buf.put_u128(marker.into_uuid().as_u128());
            }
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
            let count = take_count(buf, ID)?;
            let mut completed = Vec::with_capacity(count);
            for _ in 0..count {
                completed.push(MessageMarker::new(take_uuid(buf)?));
            }
            Ok(Source::Messages(completed))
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
                let text = take_text(buf)?;
                let name = StateName::try_new(&*text).map_err(|_| DecodeError::Name)?;
                // The encoder writes a trimmed name, so other bytes are
                // corrupt.
                if name.as_str() != &*text {
                    return Err(DecodeError::Name);
                }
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

/// Reads a count of items that take at least `width` bytes each. The bytes
/// must hold that many items, so a corrupt count never sizes an allocation.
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

/// Stored bytes that are not a decision of the current format.
#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
pub(crate) enum DecodeError {
    /// A later release wrote the decision in a format that this release
    /// cannot read.
    #[error("the batch decision has format {0}, which this release cannot read")]
    Unsupported(u8),
    /// The format is earlier than the current format, and no release wrote
    /// it, so the bytes are corrupt.
    #[error("the batch decision has format {0}, which no release writes")]
    Unknown(u8),
    /// The bytes end inside a field.
    #[error("the batch decision ends inside a field")]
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
    /// A collection name is empty or has whitespace at an end.
    #[error("a batch decision collection name is empty or not trimmed")]
    Name,
    /// The destination list does not hold each destination of the outputs
    /// once, in the order of first use.
    #[error("the destination list of a batch decision does not match its outputs")]
    DestinationList,
    /// The decision breaks an invariant or exceeds a batch limit.
    #[error(transparent)]
    Invalid(#[from] InvalidDecision),
}

impl ClassifyError for DecodeError {
    /// Corrupt bytes are permanent. A later format is terminal: this release
    /// must not own the segment, and an owner of a later release can recover
    /// it.
    fn classify_error(&self) -> ErrorCategory {
        match self {
            Self::Unsupported(_) => ErrorCategory::Terminal,
            Self::Unknown(_)
            | Self::Truncated
            | Self::Trailing(_)
            | Self::Tag(..)
            | Self::Destination(_)
            | Self::Text
            | Self::Name
            | Self::DestinationList
            | Self::Invalid(_) => ErrorCategory::Permanent,
        }
    }
}

impl From<TryGetError> for DecodeError {
    fn from(_: TryGetError) -> Self {
        Self::Truncated
    }
}
