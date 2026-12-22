//! Tests of the outcome proof: the passes against a model log, and the whole
//! proof against a real broker.

use super::*;
use crate::Offset;
use crate::decision::limits::Limits;
use crate::decision::{
    BatchId, Decision, Destination, InvalidDecision, Output, RecordFingerprint, Run, SegmentKey,
    Source, Stage,
};
use crate::record::RecordId;
use crate::state::session::sealed::MessageMarker;
use crate::timers::datetime::CompactDateTime;
use color_eyre::Result;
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
    Ok(Arc::new(Targets::new(segment, &decision)?))
}

#[test]
fn a_kafka_record_cannot_fill_two_replay_slots() -> Result<()> {
    let id = RecordId::from("record");
    let first = output("a".into(), 0, 8, &id);
    let other = output("b".into(), 0, 8, &id);
    let partition = output("a".into(), 1, 8, &id);
    let deadline = CompactDateTime::from(1000_u32);
    let distinct = targets(vec![first, other, partition], deadline)?;
    assert_eq!(distinct.slots(), 3);

    let repeated = targets(vec![first, other, partition, first], deadline);
    assert!(
        matches!(repeated, Err(error) if error.downcast_ref::<InvalidDecision>() == Some(&InvalidDecision::RepeatedOffset)),
        "recovery accepted a repeated offset"
    );
    Ok(())
}

/// The reason of a stopped proof, or `None` for any other result.
fn reason<T>(result: &Result<T, OutcomeError>) -> Option<Reason> {
    match result {
        Err(OutcomeError::Stopped { reason, .. }) => Some(*reason),
        _ => None,
    }
}
