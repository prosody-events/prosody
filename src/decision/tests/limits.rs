//! Tests of the batch limits, at each limit and one unit over. Each test
//! checks construction and decoding together, under the default limits and
//! under larger call limits.

use super::*;
use crate::KafkaCluster;
use crate::consumer::CallLimitError;
use crate::decision::check::OverLimit;
use crate::decision::limits::{
    Budget, CLIENT, DECISION_BYTES, DESTINATIONS, LimitsError, RUNS, TRANSACTION, needed_records,
};
use crate::decision::store::{
    DecisionStore, DecisionWriter, MemoryDecisionStore, OpenError, Pending, Stored,
};
use crate::error::{ClassifyError, ErrorCategory};
use crate::test_util::kafka::consumer;
use tokio::runtime::Builder;

/// A decision whose version text pads the encoding to `size` bytes. It has
/// `runs` runs and `records` outputs in all, which go in turn to each run and
/// to each of `destinations` distinct topics. It is unchecked, so it can
/// exceed a limit.
fn padded(size: usize, runs: usize, records: usize, destinations: usize) -> Decision {
    let topics: Vec<Destination> = (0..destinations)
        .map(|index| Destination {
            name: Topic::from(&*format!("t{index}")),
        })
        .collect();
    let mut runs: SmallVec<[Run; 1]> = (0..runs)
        .map(|index| Run {
            key: "k".into(),
            source: Source::Messages(smallvec![MessageMarker::new(Uuid::from_u128(
                index as u128
            ))]),
            stage: Stage::Clean,
            outputs: SmallVec::new(),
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
    for limits in tiers()? {
        let (records, len) = (limits.call().records, limits.decision());
        assert_eq!(needed_records(len, records), records, "a full decision");
        assert_eq!(needed_records(len + 1, 1), records + 1, "one byte over");
    }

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
    let bytes = 128 * 1024 * 1024;
    let wide = Limits::new(Budget {
        records: TRANSACTION.records,
        bytes,
    })?;
    let queue = Budget {
        records: CLIENT.records,
        bytes,
    };
    assert_eq!(wide.queue(), queue, "the queue of a call above 64 MiB");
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
/// valid, and one byte more needs a call limit one record larger. Under
/// smaller limits the decoder reports a valid decision as incompatible,
/// which is transient, and malformed bytes as invalid, which is permanent.
#[test]
fn decision_bytes_limit() -> Result<()> {
    for limits in tiers()? {
        let (records, limit) = (limits.call().records, limits.decision());
        let full = rebuild(&padded(limit, 1, records, 1), limits)??;
        assert_eq!(full.encode().len(), limit, "the full decision");

        let over = rebuild(&padded(limit + 1, 1, records, 1), limits)?;
        let error = OverLimit {
            needed: records + 1,
            limit: records,
        };
        assert_eq!(over, Err(error.into()), "one byte over {limit}");

        if limits != Limits::DEFAULT {
            let smaller = Decision::decode(full.encode(), Limits::DEFAULT);
            let error = OverLimit {
                needed: records,
                limit: TRANSACTION.records,
            };
            assert_eq!(smaller, Err(error.into()), "under the default limits");
            let category = smaller.err().map(|error| error.classify_error());
            assert_eq!(category, Some(ErrorCategory::Transient), "incompatible");
        }
    }
    let invalid = DecodeError::Invalid(InvalidDecision::Empty).classify_error();
    assert_eq!(invalid, ErrorCategory::Permanent, "invalid");
    Ok(())
}

/// A row with a decision over the call limit of the client does not open,
/// and keeps its bytes. An owner with the larger limit opens it.
#[test]
fn incompatible_row_waits_for_larger_limits() -> Result<()> {
    let runtime = Builder::new_current_thread().enable_all().build()?;
    runtime.block_on(async {
        let large = call(10_000)?;
        let decision = rebuild(&padded(large.decision(), 1, 10_000, 1), large)??;
        let store = MemoryDecisionStore::default();
        let key = SegmentKey::new(Topic::from("t"), 0, "group");
        let Ok(()) = store.write(key, decision.encode()).await;

        let opened = DecisionWriter::open(store.clone(), key, Limits::DEFAULT).await;
        let error = OverLimit {
            needed: 10_000,
            limit: TRANSACTION.records,
        };
        assert!(
            matches!(opened, Err(OpenError::Decode(DecodeError::Incompatible(over))) if over == error),
            "opened {opened:?}"
        );
        let Ok(row) = store.read(key).await;
        assert_eq!(row, Stored::Value(decision.encode()), "the row changed");

        let (_, pending) = DecisionWriter::open(store, key, large).await?;
        assert_eq!(pending, Pending::Decided(Box::new(decision)), "the larger limits");
        Ok(())
    })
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
        let over = rebuild(&padded(0, 2, limit + 1, 1), limits)?;
        let error = OverLimit {
            needed: limit + 1,
            limit,
        };
        assert_eq!(over, Err(error.into()), "one record over {limit}");
    }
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

/// Preflight and prepare must agree at the longest key and one byte over.
/// The encoded decision gives the metadata size for each source and stage.
#[quickcheck]
fn preflight_matches_prepare(mut decision: Decision, large: bool, fewer: u8) -> Result<()> {
    let limit = if large { 10_000_usize } else { 1_024 };
    let records = limit - usize::from(fewer);
    let config = consumer()
        .max_transactional_sends_per_call(limit)
        .build(&KafkaCluster::mock())?;
    let preflight = config.transactional_send_limits()?;

    decision.runs.truncate(1);
    let run = &mut decision.runs[0];
    let source = match &mut run.source {
        Source::Messages(ids) if ids.is_empty() => TransactionalSource::Commit,
        Source::Messages(ids) => {
            ids.truncate(1);
            TransactionalSource::Message
        }
        Source::Timer { reload, .. } => match reload {
            None => TransactionalSource::Timer,
            Some(Reload::Message(_)) => TransactionalSource::DeferredMessage,
            Some(Reload::Timer(_)) => TransactionalSource::DeferredTimer,
        },
    };
    let names = match &run.stage {
        Stage::Clean => vec![],
        Stage::Staged { collections, .. } => {
            collections.iter().map(|(_, name)| name.clone()).collect()
        }
    };

    let variable = 32 * run.outputs.len() + run.key.len();
    let fixed = run.encoded_len() - variable;
    let metadata = decision.encode().len() - variable;
    let available = 32_768 + 32 * usize::from(fewer);
    let longest = available - metadata;
    let destinations = decision.destinations();
    let topics = destinations
        .iter()
        .map(|topic| topic.name)
        .collect::<Vec<_>>();

    for (count, length) in [
        (records, longest - 1),
        (records, longest),
        (records, longest + 1),
        (limit, 33 * 1024),
        (limit, 40 * 1024),
    ] {
        let available = 32_768 + 32 * (limit - count);
        let key = Key::from("k".repeat(length));
        let checked =
            preflight.check_decision(count, source, &key, &decision.version, &topics, &names);
        let required = metadata + length;
        let expected = available
            .checked_sub(required)
            .ok_or(CallLimitError::Metadata {
                required,
                available,
            });
        assert_eq!(
            checked, expected,
            "metadata for {count} outputs and a {length}-byte key"
        );

        let prepared = Decision::check_planned(
            &decision.version,
            &destinations,
            fixed + length,
            count,
            call(limit)?,
        );
        assert_eq!(
            checked.is_ok(),
            prepared.is_ok(),
            "prepare with a {length}-byte key"
        );
    }
    Ok(())
}
