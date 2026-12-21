//! The frozen wire format of a [`Decision`].
//!
//! The first byte selects the format. Format 2 uses big-endian fixed-width
//! fields and `u32` counts and lengths:
//!
//! ```text
//! [format: u8 = 2][batch: 16][deadline: u32][version_len: u32][version]
//! [destination_count: u32]
//!   destination_count × [name_len: u32][name]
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

use super::check::{InvalidDecision, OverLimit, check, check_limits};
use super::decode::{DecodeError, decode};
use super::limits::Limits;
use super::{BatchId, Decision, Destination, Run, Source, Stage, TransactionalSource};
use crate::Key;
use crate::state::session::sealed::Reload;
use crate::state::{StateName, TimerEventRef};
use crate::timers::datetime::CompactDateTime;
use bytes::{BufMut, Bytes, BytesMut};
use smallvec::SmallVec;
use std::sync::Arc;

/// The format byte that this codec writes.
pub(super) const FORMAT: u8 = 2;
/// The width of an id, a fingerprint, or a stage id.
pub(super) const ID: usize = 16;
/// The width of a count or a length.
pub(super) const LEN: usize = 4;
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
        runs: SmallVec<[Run; 1]>,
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
    /// writes. It checks each count before it allocates, then the invariants
    /// of [`Decision::new`], and then the call limit.
    ///
    /// # Errors
    ///
    /// Returns [`DecodeError::Unsupported`] for a later format,
    /// [`DecodeError::Incompatible`] for a valid decision over `limits`, and
    /// another [`DecodeError`] for corrupt bytes.
    pub(crate) fn decode(bytes: Bytes, limits: Limits) -> Result<Self, DecodeError> {
        decode(bytes, limits)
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

    /// The size of the fixed fields of a decision with dedup version
    /// `version`, in bytes: the format, batch, deadline, version, and the
    /// counts of destinations and runs. The size of a planned decision is
    /// this, plus [`Destination::encoded_len`] of each distinct destination,
    /// plus [`Run::encoded_len`] of each run.
    pub(crate) fn header_len(version: &str) -> usize {
        HEADER + version.len()
    }

    /// The exact size of the encoding with `destinations`.
    pub(super) fn size(&self, destinations: &[Destination]) -> usize {
        let runs = self.runs.iter().map(Run::encoded_len).sum();
        size(&self.version, destinations, runs)
    }

    /// The size of the decision of one planned run. The run takes `run`
    /// bytes before its `records` outputs, per [`Run::planned_len`]. Its
    /// outputs go to the distinct `destinations`, and its dedup ids have the
    /// version `version`.
    pub(crate) fn planned_len(
        version: &str,
        destinations: &[Destination],
        run: usize,
        records: usize,
    ) -> usize {
        size(version, destinations, run + OUTPUT * records)
    }

    /// Checks that the decision of one planned run fits `limits`, with the
    /// arguments of [`Self::planned_len`]. A prepare checks it before it
    /// reserves capacity.
    ///
    /// # Errors
    ///
    /// Returns [`OverLimit`] when the decision needs a larger call limit.
    pub(crate) fn check_planned(
        version: &str,
        destinations: &[Destination],
        run: usize,
        records: usize,
        limits: Limits,
    ) -> Result<(), OverLimit> {
        let len = Self::planned_len(version, destinations, run, records);
        check_limits(len, records, limits)
    }
}

/// The size of a decision with dedup version `version`, the distinct
/// `destinations`, and runs of `runs` bytes.
fn size(version: &str, destinations: &[Destination], runs: usize) -> usize {
    let destinations: usize = destinations.iter().map(Destination::encoded_len).sum();
    Decision::header_len(version) + destinations + runs
}

impl Destination {
    /// The size of the destination in an encoding, in bytes.
    pub(crate) fn encoded_len(&self) -> usize {
        LEN + self.name.len()
    }
}

impl Run {
    /// The size of the run in an encoding, in bytes. A new destination of the
    /// run adds [`Destination::encoded_len`].
    pub(crate) fn encoded_len(&self) -> usize {
        let source = match &self.source {
            Source::Messages(completed) => Source::messages_len(completed.len()),
            Source::Timer { reload, .. } => Source::timer_len(*reload),
        };
        let stage = match &self.stage {
            Stage::Clean => Stage::staged_len([]),
            Stage::Staged { collections, .. } => {
                Stage::staged_len(collections.iter().map(|(_, name)| name))
            }
        };
        Self::planned_len(&self.key, source, stage) + OUTPUT * self.outputs.len()
    }

    /// The size in an encoding of a run of `key` without its outputs. Its
    /// source takes `source` bytes and its stage `stage` bytes.
    pub(crate) fn planned_len(key: &Key, source: usize, stage: usize) -> usize {
        LEN + key.len() + source + stage + LEN
    }
}

impl Source {
    /// The size in an encoding of a source that names `count` messages.
    pub(crate) fn messages_len(count: usize) -> usize {
        1 + LEN + ID * count
    }

    /// The size in an encoding of a timer source whose deferred retry loaded
    /// `reload`.
    pub(crate) fn timer_len(reload: Option<Reload>) -> usize {
        match reload {
            None => TransactionalSource::Timer,
            Some(Reload::Message(_)) => TransactionalSource::DeferredMessage,
            Some(Reload::Timer(_)) => TransactionalSource::DeferredTimer,
        }
        .encoded_len()
    }
}

impl TransactionalSource {
    /// The source bytes of one call in its own decision.
    pub(crate) fn encoded_len(self) -> usize {
        const FIRED: usize = 1 + TIMER + 1;
        match self {
            Self::Message => Source::messages_len(1),
            Self::Commit => Source::messages_len(0),
            Self::Timer => FIRED,
            Self::DeferredMessage => FIRED + ID,
            Self::DeferredTimer => FIRED + TIMER,
        }
    }
}

impl Stage {
    /// The size in an encoding of a stage that names the collections
    /// `names`. No name is a clean stage.
    pub(crate) fn staged_len<'a>(names: impl IntoIterator<Item = &'a StateName>) -> usize {
        let mut names = names.into_iter().peekable();
        if names.peek().is_none() {
            return 1;
        }
        let names: usize = names.map(|name| 1 + LEN + name.as_str().len()).sum();
        1 + ID + LEN + names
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
            for (state_type, name) in collections {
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
