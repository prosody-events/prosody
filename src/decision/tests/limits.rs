//! Tests of the batch limits, at each limit and one unit over.

use super::*;
use crate::consumer::ConsumerConfiguration;
use crate::consumer::startup::MaxUncommitted;
use crate::decision::limits::{CLIENT, DECISION_BYTES, DESTINATIONS, TRANSACTION, ready_runs};

/// A decision of one run whose version text pads the encoding to `size`
/// bytes, and whose outputs go to `destinations` distinct topics with
/// `records` outputs in all. It is unchecked, so it can exceed a limit.
fn padded(size: usize, records: usize, destinations: usize) -> Decision {
    let topics: Vec<Destination> = (0..destinations)
        .map(|index| Destination {
            name: Topic::from(&*format!("t{index}")),
            id: TopicId::from(Uuid::from_u128(index as u128)),
        })
        .collect();
    let outputs = (0..records)
        .map(|index| Output {
            destination: topics[index % destinations],
            partition: 0,
            offset: index as Offset,
            record: RecordFingerprint(index as u128),
        })
        .collect();
    let mut decision = Decision {
        batch: BatchId(Uuid::from_u128(1)),
        version: "".into(),
        deadline: CompactDateTime::from(0_u32),
        runs: vec![Run {
            key: "k".into(),
            source: Source::Messages(vec![MessageMarker::new(Uuid::from_u128(2))]),
            stage: Stage::Clean,
            outputs,
        }],
    };
    let padding = size.saturating_sub(decision.encoded_len());
    decision.version = "v".repeat(padding).into();
    decision
}

/// A decision of exactly [`DECISION_BYTES`] is valid, and one byte more is
/// rejected. The decoder checks the size before it reads a field.
#[test]
fn decision_bytes_limit() -> Result<()> {
    let full = rebuild(&padded(DECISION_BYTES, 1, 1))??;
    assert_eq!(full.encode().len(), DECISION_BYTES, "the full decision");

    let over = rebuild(&padded(DECISION_BYTES + 1, 1, 1))?;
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
    let mut decision = padded(DECISION_BYTES, TRANSACTION.records, 1);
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

/// A decision holds at most the records of one transaction.
#[test]
fn records_limit() -> Result<()> {
    rebuild(&padded(0, TRANSACTION.records, 1))??;
    let over = rebuild(&padded(0, TRANSACTION.records + 1, 1))?;
    assert_eq!(
        over,
        Err(InvalidDecision::Records(TRANSACTION.records + 1)),
        "one record over"
    );
    Ok(())
}

/// A decision sends to at most [`DESTINATIONS`] distinct topics.
#[test]
fn destinations_limit() -> Result<()> {
    rebuild(&padded(0, DESTINATIONS, DESTINATIONS))??;
    let over = rebuild(&padded(0, DESTINATIONS + 1, DESTINATIONS + 1))?;
    assert_eq!(
        over,
        Err(InvalidDecision::Destinations(DESTINATIONS + 1)),
        "one topic over"
    );
    Ok(())
}

/// The client budget holds eight full transactions.
#[test]
fn client_holds_eight_transactions() {
    assert_eq!(CLIENT.records, 8 * TRANSACTION.records, "records");
    assert_eq!(CLIENT.bytes, 8 * TRANSACTION.bytes, "bytes");
}

/// The ready runs of a partition are the smaller of 64 and the resolved
/// `max_uncommitted`.
#[quickcheck]
fn prop_ready_runs(max_uncommitted: u16) -> Result<()> {
    let max_uncommitted = usize::from(max_uncommitted) % 1024 + 1;
    let consumer = ConsumerConfiguration::builder()
        .bootstrap_servers(vec!["kafka:9092".to_owned()])
        .group_id("ready")
        .max_uncommitted(max_uncommitted)
        .build()?;
    let resolved = MaxUncommitted::without_scheduler(&consumer);
    ensure!(
        ready_runs(resolved) == max_uncommitted.min(64),
        "ready runs"
    );
    Ok(())
}
