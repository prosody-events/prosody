//! The decoder of the frozen wire format that [`codec`](super::codec)
//! describes.
//!
//! The decoder checks each count against the bytes that remain before it
//! allocates, so corrupt bytes never size an allocation. It checks the call
//! limit of the client last, so a valid decision over that limit is
//! incompatible, not corrupt.

use super::check::{
    InvalidDecision, OverLimit, check_destinations, check_limits, check_runs, check_shape,
};
use super::codec::{Destinations, FORMAT, ID, LEN, OUTPUT};
use super::limits::Limits;
use super::{BatchId, Decision, Destination, Output, RecordFingerprint, Run, Source, Stage};
use crate::Topic;
use crate::error::{ClassifyError, ErrorCategory};
use crate::state::marker::StageId;
use crate::state::session::sealed::{MessageMarker, Reload};
use crate::state::{StateName, StateType, TimerEventRef};
use crate::timers::TimerType;
use crate::timers::datetime::CompactDateTime;
use bytes::{Buf, Bytes, TryGetError};
use std::str::from_utf8;
use std::sync::Arc;
use thiserror::Error;
use uuid::Uuid;

/// Decodes a decision under `limits`. See [`Decision::decode`].
pub(super) fn decode(mut bytes: Bytes, limits: Limits) -> Result<Decision, DecodeError> {
    let len = bytes.len();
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

    let count = take_count(buf, LEN)?;
    check_destinations(count)?;
    let mut destinations = Destinations::with_capacity(count);
    for _ in 0..count {
        let name = Topic::from(&*take_text(buf)?);
        destinations.push(Destination { name });
    }

    // The smallest run has an empty key, an empty list of completed
    // calls, a clean stage, and no outputs. The shape check then rejects a
    // run with no outputs, as construction does.
    let count = take_count(buf, LEN + 1 + LEN + 1 + LEN)?;
    check_runs(count)?;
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
    let decision = Decision {
        batch,
        version,
        deadline,
        runs,
    };
    if decision.destinations() != destinations {
        return Err(DecodeError::DestinationList);
    }
    check_shape(&decision, &destinations)?;
    let records = decision.runs.iter().map(|run| run.outputs.len()).sum();
    check_limits(len, records, limits)?;
    Ok(decision)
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
    /// The decision breaks an invariant or a fixed ceiling.
    #[error(transparent)]
    Invalid(#[from] InvalidDecision),
    /// A valid decision needs a larger call limit than this client has. An
    /// owner with larger limits wrote it.
    #[error(
        "the pending batch of the partition needs a call limit of {} records, but this client \
         allows {}. Raise max_transactional_sends_per_call to at least {}, or move the partition \
         to a consumer that allows it",
        .0.needed, .0.limit, .0.needed
    )]
    Incompatible(#[from] OverLimit),
}

impl ClassifyError for DecodeError {
    /// Corrupt bytes are permanent. A later format is terminal: this release
    /// must not own the segment, and an owner of a later release can recover
    /// it. A decision over the call limit is transient: the owner keeps the
    /// row and retries, and a configuration change or another owner can
    /// recover it.
    fn classify_error(&self) -> ErrorCategory {
        match self {
            Self::Unsupported(_) => ErrorCategory::Terminal,
            Self::Incompatible(_) => ErrorCategory::Transient,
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
