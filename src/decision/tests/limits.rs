//! Tests of the batch limits, at each limit and one unit over. Each test
//! checks construction and decoding together, under the default limits and
//! under larger call limits.

use super::*;
use crate::decision::limits::{
    Budget, CLIENT, DECISION_BYTES, DESTINATIONS, LimitsError, RUNS, TRANSACTION,
};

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

/// The limits of a client whose calls hold `records` records and the
/// default bytes.
fn call(records: usize) -> Result<Limits> {
    Ok(Limits::new(Budget {
        records,
        bytes: TRANSACTION.bytes,
    })?)
}

/// The default limits, the least larger limit, and the required large call.
fn tiers() -> Result<[Limits; 3]> {
    Ok([Limits::DEFAULT, call(1_025)?, call(10_000)?])
}

/// The default limits are the least limits. Each record above the default
/// adds one encoded output to the decision limit, and the queue holds at
/// least one call. A limit below the default or a decision limit that
/// overflows is rejected.
#[test]
fn client_limits() -> Result<()> {
    assert_eq!(Limits::new(TRANSACTION)?, Limits::DEFAULT, "the default");
    assert_eq!(
        Limits::DEFAULT.decision(),
        DECISION_BYTES,
        "default decision"
    );
    assert_eq!(Limits::DEFAULT.queue(), CLIENT, "default queue");
    assert_eq!(
        call(1_025)?.decision(),
        65_568,
        "one record over the default"
    );
    assert_eq!(call(10_000)?.decision(), 352_768, "the large call");

    let mut run = padded(0, 1, 1, 1).runs.remove(0);
    let one = run.encoded_len();
    run.outputs.push(run.outputs[0]);
    let pointer = run.encoded_len() - one;
    assert_eq!(pointer, 32, "the encoded width of one output");
    for records in [TRANSACTION.records + 1, 10_000, 16_384] {
        let added = call(records)?.decision() - call(records - 1)?.decision();
        assert_eq!(added, pointer, "the decision growth at {records} records");
    }

    let large = Limits::new(Budget {
        records: 16_384,
        bytes: 16 * 1024 * 1024,
    })?;
    let queue = Budget {
        records: 16_384,
        bytes: CLIENT.bytes,
    };
    assert_eq!(large.queue(), queue, "the queue of the candidate maximum");
    assert_eq!(call(10_000)?.queue().records, 10_000, "a queue of one call");

    for below in [
        Budget {
            records: TRANSACTION.records - 1,
            bytes: TRANSACTION.bytes,
        },
        Budget {
            records: TRANSACTION.records,
            bytes: TRANSACTION.bytes - 1,
        },
    ] {
        assert_eq!(Limits::new(below), Err(LimitsError::Below(below)), "below");
    }
    let huge = Budget {
        records: usize::MAX,
        bytes: TRANSACTION.bytes,
    };
    assert_eq!(
        Limits::new(huge),
        Err(LimitsError::Overflow(huge)),
        "overflow"
    );
    Ok(())
}

/// A decision with every record of a call that fills the decision limit is
/// valid, and one byte more is rejected. The decoder checks the size before
/// it reads a field, so a decision over smaller limits never decodes.
#[test]
fn decision_bytes_limit() -> Result<()> {
    for limits in tiers()? {
        let (records, limit) = (limits.call().records, limits.decision());
        let full = rebuild(&padded(limit, 1, records, 1), limits)??;
        assert_eq!(full.encode().len(), limit, "the full decision");

        let over = rebuild(&padded(limit + 1, 1, records, 1), limits)?;
        let error = InvalidDecision::Bytes {
            len: limit + 1,
            limit,
        };
        assert_eq!(over, Err(error), "one byte over {limit}");

        if limits != Limits::DEFAULT {
            let smaller = Decision::decode(full.encode(), Limits::DEFAULT);
            let error = InvalidDecision::Bytes {
                len: limit,
                limit: DECISION_BYTES,
            };
            assert_eq!(smaller, Err(error.into()), "under the default limits");
        }
    }
    Ok(())
}

/// Each offset of a full decision replaced with the largest offset keeps the
/// size, so the replacement fits the limit of the decision that it replaces.
#[test]
fn offset_replacement_fits_full_decision() -> Result<()> {
    for limits in tiers()? {
        let limit = limits.decision();
        let mut decision = padded(limit, 1, limits.call().records, 1);
        let original = rebuild(&decision, limits)??.encode();
        for output in &mut decision.runs[0].outputs {
            output.offset = Offset::MAX;
        }
        let replacement = rebuild(&decision, limits)??.encode();
        assert_eq!(replacement.len(), original.len(), "the replacement size");
        assert_eq!(replacement.len(), limit, "the replacement fills {limit}");
    }
    Ok(())
}

/// A decision holds at most the records of one call.
#[test]
fn records_limit() -> Result<()> {
    for limits in tiers()? {
        let limit = limits.call().records;
        rebuild(&padded(0, 2, limit, 1), limits)??;
        let over = rebuild(&padded(0, 1, limit + 1, 1), limits)?;
        let error = InvalidDecision::Records {
            count: limit + 1,
            limit,
        };
        assert_eq!(over, Err(error), "one record over {limit}");
    }
    Ok(())
}

/// When a run before the last crosses the records limit, both paths report
/// the count at the end of that run.
#[test]
fn records_limit_counts_each_run() -> Result<()> {
    let limit = TRANSACTION.records;
    let per_run = limit / 2 + 1;
    let over = rebuild(&padded(0, 3, 3 * per_run, 1), Limits::DEFAULT)?;
    let error = InvalidDecision::Records {
        count: 2 * per_run,
        limit,
    };
    assert_eq!(
        over,
        Err(error),
        "the second of three runs crosses the limit"
    );
    Ok(())
}

/// A decision holds at most [`RUNS`] runs.
#[test]
fn runs_limit() -> Result<()> {
    rebuild(&padded(0, RUNS, RUNS, 1), Limits::DEFAULT)??;
    let over = rebuild(&padded(0, RUNS + 1, RUNS + 1, 1), Limits::DEFAULT)?;
    assert_eq!(over, Err(InvalidDecision::Runs(RUNS + 1)), "one run over");
    Ok(())
}

/// A decision sends to at most [`DESTINATIONS`] distinct topics.
#[test]
fn destinations_limit() -> Result<()> {
    rebuild(&padded(0, 1, DESTINATIONS, DESTINATIONS), Limits::DEFAULT)??;
    let over = rebuild(
        &padded(0, 1, DESTINATIONS + 1, DESTINATIONS + 1),
        Limits::DEFAULT,
    )?;
    assert_eq!(
        over,
        Err(InvalidDecision::Destinations(DESTINATIONS + 1)),
        "one topic over"
    );
    Ok(())
}
