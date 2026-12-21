//! Tests of the outcome proof: the passes against a model log, and the whole
//! proof against a real broker.

use super::*;
use crate::Offset;
use crate::decision::limits::Limits;
use crate::decision::{
    BatchId, Decision, Destination, Output, RecordFingerprint, Run, SegmentKey, Source, Stage,
};
use crate::record::RecordId;
use crate::state::session::sealed::MessageMarker;
use crate::timers::datetime::CompactDateTime;
use color_eyre::eyre::{OptionExt, Result};
use smallvec::smallvec;
use uuid::Uuid;

mod broker;
mod fixture;
mod model;
mod retry;

/// One saved output at the given coordinates, for the record `id`.
fn output(topic: Topic, partition: Partition, offset: Offset, id: &RecordId) -> Output {
    Output {
        destination: Destination { name: topic },
        partition,
        offset,
        record: RecordFingerprint::from(id),
    }
}

/// The targets of a decision with one run that sent `outputs` in this order,
/// with the recovery deadline `deadline`.
///
/// # Errors
///
/// Returns an error when the decision is invalid or has no output.
fn targets(outputs: Vec<Output>, deadline: CompactDateTime) -> Result<Arc<Targets>> {
    let decision = Decision::new(
        BatchId::new(),
        "1".into(),
        deadline,
        smallvec![Run {
            key: "key".into(),
            source: Source::Messages(smallvec![MessageMarker::new(Uuid::from_u128(0xa1))]),
            stage: Stage::Clean,
            outputs: outputs.into(),
        }],
        Limits::DEFAULT,
    )?;
    let segment = SegmentKey::new(Topic::from("source"), 0, "group");
    Targets::new(segment, &decision)
        .map(Arc::new)
        .ok_or_eyre("a batch has no output")
}

/// The reason of a stopped proof, or `None` for any other result.
fn reason<T>(result: &Result<T, OutcomeError>) -> Option<Reason> {
    match result {
        Err(OutcomeError::Stopped { reason, .. }) => Some(*reason),
        _ => None,
    }
}
