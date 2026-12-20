//! Tests of the batch limits, at each limit and one unit over. Each test
//! checks construction and decoding together.

use super::*;
use crate::decision::limits::{DECISION_BYTES, DESTINATIONS, RUNS, TRANSACTION};

/// A decision whose version text pads the encoding to `size` bytes. It has
/// `runs` runs and `records` outputs in all, which go in turn to each run and
/// to each of `destinations` distinct topics. It is unchecked, so it can
/// exceed a limit.
fn padded(size: usize, runs: usize, records: usize, destinations: usize) -> Decision {
    let topics: Vec<Destination> = (0..destinations)
        .map(|index| Destination {
            name: Topic::from(&*format!("t{index}")),
            id: TopicId::from(Uuid::from_u128(index as u128)),
        })
        .collect();
    let mut runs: Vec<Run> = (0..runs)
        .map(|index| Run {
            key: "k".into(),
            source: Source::Messages(vec![MessageMarker::new(Uuid::from_u128(index as u128))]),
            stage: Stage::Clean,
            outputs: Vec::new(),
        })
        .collect();
    let count = runs.len();
    for index in 0..records {
        runs[index % count].outputs.push(Output {
            destination: topics[index % destinations],
            partition: 0,
            offset: index as Offset,
            record: RecordFingerprint(index as u128),
        });
    }
    let mut decision = Decision {
        batch: BatchId(Uuid::from_u128(1)),
        version: "".into(),
        deadline: CompactDateTime::from(0_u32),
        runs,
    };
    let padding = size.saturating_sub(decision.size(&decision.destinations()));
    decision.version = "v".repeat(padding).into();
    decision
}

/// A decision of exactly [`DECISION_BYTES`] is valid, and one byte more is
/// rejected. The decoder checks the size before it reads a field.
#[test]
fn decision_bytes_limit() -> Result<()> {
    let full = rebuild(&padded(DECISION_BYTES, 1, 1, 1))??;
    assert_eq!(full.encode().len(), DECISION_BYTES, "the full decision");

    let over = rebuild(&padded(DECISION_BYTES + 1, 1, 1, 1))?;
    assert_eq!(
        over,
        Err(InvalidDecision::Bytes(DECISION_BYTES + 1)),
        "one byte over"
    );
    Ok(())
}

/// A replacement of a full decision with the widest new offsets has the same
/// size, so it fits the budget of the decision that it replaces.
#[test]
fn offset_replacement_fits_full_decision() -> Result<()> {
    let mut decision = padded(DECISION_BYTES, 1, TRANSACTION.records, 1);
    let original = rebuild(&decision)??.encode();
    for (output, offset) in decision.runs[0]
        .outputs
        .iter_mut()
        .zip([Offset::MAX, 0].into_iter().cycle())
    {
        output.offset = offset;
    }
    let replacement = rebuild(&decision)??.encode();
    assert_eq!(replacement.len(), original.len(), "the replacement size");
    assert_eq!(
        replacement.len(),
        DECISION_BYTES,
        "the replacement fills the budget"
    );
    Ok(())
}

/// A decision holds at most the records of one transaction. When a run
/// before the last crosses the limit, both paths report the count at the end
/// of that run.
#[test]
fn records_limit() -> Result<()> {
    rebuild(&padded(0, 2, TRANSACTION.records, 1))??;

    let per_run = TRANSACTION.records / 2 + 1;
    let over = rebuild(&padded(0, 3, 3 * per_run, 1))?;
    assert_eq!(
        over,
        Err(InvalidDecision::Records(2 * per_run)),
        "the second of three runs crosses the limit"
    );
    Ok(())
}

/// A decision holds at most [`RUNS`] runs.
#[test]
fn runs_limit() -> Result<()> {
    rebuild(&padded(0, RUNS, RUNS, 1))??;
    let over = rebuild(&padded(0, RUNS + 1, RUNS + 1, 1))?;
    assert_eq!(over, Err(InvalidDecision::Runs(RUNS + 1)), "one run over");
    Ok(())
}

/// A decision sends to at most [`DESTINATIONS`] distinct topics.
#[test]
fn destinations_limit() -> Result<()> {
    rebuild(&padded(0, 1, DESTINATIONS, DESTINATIONS))??;
    let over = rebuild(&padded(0, 1, DESTINATIONS + 1, DESTINATIONS + 1))?;
    assert_eq!(
        over,
        Err(InvalidDecision::Destinations(DESTINATIONS + 1)),
        "one topic over"
    );
    Ok(())
}
