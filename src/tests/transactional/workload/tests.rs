//! The release checks of large calls, over the memory decision store and the
//! broker of `docker-compose.yaml`.
//!
//! Each test logs its measurements at info. Set
//! `PROSODY_LOG=prosody::tests::transactional::workload=info` to see them.
//! The numbers of a local run are rehearsal data only: they cannot set a
//! supported limit.

use super::Case;
use super::dispatch::{Observed, output_key, run};
use super::member::End;
use crate::decision::store::{MemoryDecisionStore, Pending};
use crate::decision::{Decision, RecordFingerprint};
use crate::record::RecordId;
use crate::test_util::TEST_RUNTIME;
use crate::tracing::init_test_logging;
use bytes::Bytes;
use color_eyre::eyre::{Result, bail, ensure, eyre};
use tracing::info;

/// A call at the record target publishes in one transaction under one
/// decision. Each key is visible once, at the offset and with the fingerprint
/// that the decision names. The segment row takes two writes after its
/// initialization, and the row ends idle.
///
/// Falsify: skip the clear of the decision, or enqueue one output twice.
#[test]
fn a_call_at_the_record_target_publishes_once() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        let case = Case::TARGET;
        let observed = run(case, MemoryDecisionStore::default(), false).await?;
        report("published", case, &observed)?;
        published(case, &observed)
    })
}

/// A broker abort after the decision keeps the decision for recovery. No
/// record of the transaction is visible, the handler runs once, both
/// collections promoted, and the source stays uncommitted.
///
/// Recovery of the kept decision waits on #168. It must then publish one
/// replacement transaction without a handler call, save the replacement
/// offsets with the same fingerprints, show one copy of each key, clear the
/// row, and commit the source. Measure the time to prove the abort apart
/// from the resend.
///
/// Falsify: clear the row after a failed commit, or commit in place of the
/// injected abort.
#[test]
fn a_broker_abort_after_the_decision_keeps_the_decision() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        let case = Case::TARGET;
        let observed = run(case, MemoryDecisionStore::default(), true).await?;
        report("aborted", case, &observed)?;
        kept(case, &observed)
    })
}

/// A call one record over the call limit fails before any decision. It
/// opens no transaction, writes no decision, shows no record, and leaves no
/// committed state.
///
/// Falsify: remove the record limit of the prepare.
#[test]
fn a_call_over_the_limit_is_rejected_before_the_decision() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        let case = Case::OVER;
        let observed = run(case, MemoryDecisionStore::default(), false).await?;
        report("rejected", case, &observed)?;
        rejected(&observed)
    })
}

/// The release requirement: one call with 10,000 small outputs publishes in
/// one transaction under one decision, and a broker abort after the decision
/// keeps that decision. One record over the call limit fails before the
/// decision.
#[test]
#[ignore = "needs the call limit of #170 and #171 and the decision size of #194"]
fn ten_thousand_outputs_publish_in_one_transaction() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        let case = Case::REQUIRED;
        let observed = Box::pin(run(case, MemoryDecisionStore::default(), false)).await?;
        report("published", case, &observed)?;
        published(case, &observed)?;

        let observed = Box::pin(run(case, MemoryDecisionStore::default(), true)).await?;
        report("aborted", case, &observed)?;
        kept(case, &observed)?;

        let over = Case {
            records: case.records + 1,
            ..case
        };
        let observed = Box::pin(run(over, MemoryDecisionStore::default(), false)).await?;
        report("rejected", over, &observed)?;
        rejected(&observed)
    })
}

/// The candidate maximum: 12,000 small outputs, and 16,384 outputs of close
/// to 16 MiB together, each publish in one transaction under the candidate
/// limit.
#[test]
#[ignore = "needs the call limit of #170 and #171 and the decision size of #194"]
fn the_candidate_maximum_publishes_in_one_transaction() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        for case in [Case::BETWEEN, Case::CORNER] {
            let observed = Box::pin(run(case, MemoryDecisionStore::default(), false)).await?;
            report("published", case, &observed)?;
            published(case, &observed)?;
        }
        Ok(())
    })
}

/// Checks a published call of `case`.
fn published(case: Case, observed: &Observed) -> Result<()> {
    ensure!(observed.decided, "the call never reached its decision");
    ensure!(
        observed.calls == 1,
        "the handler ran {} times",
        observed.calls
    );
    let decision = decision(case, observed)?;
    outputs(case, &decision, observed)?;

    let writes = observed.log.writes.iter().map(|row| !row.is_empty());
    ensure!(
        writes.eq([false, true, false]),
        "the row writes were {:?}, not the idle row, the decision and the clear",
        observed.log.writes
    );
    ensure!(
        observed.log.reads == 1,
        "the coordinator read the row {} times",
        observed.log.reads
    );
    transaction(case, observed, End::Committed)?;
    ensure!(
        observed.pending == Pending::Idle,
        "the row did not end idle"
    );
    ensure!(observed.state == observed.expected, "{:?}", observed.state);
    ensure!(observed.source == Some(0), "the source did not commit");
    Ok(())
}

/// Checks a call of `case` whose transaction the broker aborted after the
/// decision.
fn kept(case: Case, observed: &Observed) -> Result<()> {
    ensure!(observed.decided, "the call never reached its decision");
    ensure!(
        observed.calls == 1,
        "the handler ran {} times",
        observed.calls
    );
    ensure!(
        observed.outputs.is_empty(),
        "{} records of the aborted transaction are visible",
        observed.outputs.len()
    );
    let decision = decision(case, observed)?;
    ensure!(
        observed.pending == Pending::Decided(decision),
        "the row does not keep the decision"
    );
    ensure!(
        observed.log.writes.len() == 2,
        "the row took {} writes, not the idle row and the decision",
        observed.log.writes.len()
    );
    transaction(case, observed, End::Injected)?;
    ensure!(observed.state == observed.expected, "{:?}", observed.state);
    ensure!(observed.source.is_none(), "the source committed");
    Ok(())
}

/// Checks a call that failed before its decision.
fn rejected(observed: &Observed) -> Result<()> {
    ensure!(!observed.decided, "the call reached a decision");
    ensure!(
        observed.calls == 1,
        "the handler ran {} times",
        observed.calls
    );
    ensure!(
        observed.outputs.is_empty() && observed.transactions.is_empty(),
        "the call sent {} records in {:?}",
        observed.outputs.len(),
        observed.transactions
    );
    ensure!(
        observed.log.decisions().next().is_none(),
        "the call wrote a decision"
    );
    ensure!(observed.pending == Pending::Idle, "the row is not idle");
    ensure!(
        observed.state.values().all(Option::is_none),
        "a collection kept the state of the rejected call: {:?}",
        observed.state
    );
    Ok(())
}

/// The one decision of the run. Its size fits the decision limit of `case`.
fn decision(case: Case, observed: &Observed) -> Result<Decision> {
    let mut decisions = observed.log.decisions();
    let (Some(bytes), None) = (decisions.next(), decisions.next()) else {
        bail!("the run did not save exactly one decision");
    };
    let limit = case.limits.decision();
    ensure!(
        bytes.len() <= limit,
        "the decision has {} bytes, over the limit of {limit}",
        bytes.len()
    );
    Ok(Decision::decode(bytes.clone())?)
}

/// Checks that the destination shows each output of `case` once, in call
/// order, at the offset and with the fingerprint that `decision` names.
fn outputs(case: Case, decision: &Decision, observed: &Observed) -> Result<()> {
    let [run] = decision.runs() else {
        bail!("the decision has {} runs", decision.runs().len());
    };
    ensure!(
        run.outputs.len() == case.records && observed.outputs.len() == case.records,
        "the decision names {} outputs, and the reader saw {} of {}",
        run.outputs.len(),
        observed.outputs.len(),
        case.records
    );
    for (n, (output, seen)) in run.outputs.iter().zip(&observed.outputs).enumerate() {
        let id = seen
            .id
            .as_deref()
            .ok_or_else(|| eyre!("{} has no id", seen.key))?;
        ensure!(
            seen.key == output_key(n)
                && output.partition == 0_i32
                && output.offset == seen.offset
                && output.record == RecordFingerprint::from(&RecordId::from(id)),
            "output {n} is {output:?} in the decision and {seen:?} on the broker"
        );
    }
    Ok(())
}

/// Checks that the run had one transaction of every output of `case`, which
/// ended as `end`.
fn transaction(case: Case, observed: &Observed, end: End) -> Result<()> {
    let [transaction] = observed.transactions.as_slice() else {
        bail!("the run had transactions {:?}", observed.transactions);
    };
    ensure!(
        transaction.end == end && transaction.records == case.records,
        "the transaction {transaction:?} is not one {end:?} of {} records",
        case.records
    );
    Ok(())
}

/// Logs the measurements of `observed`.
fn report(outcome: &str, case: Case, observed: &Observed) -> Result<()> {
    let decision = observed.log.decisions().map(Bytes::len).max();
    let [before, open, after] = observed.rss;
    let transaction = observed.transactions.first();
    info!(
        outcome,
        records = i64::try_from(case.records)?,
        pad = i64::try_from(case.pad)?,
        limit = ?case.limits,
        decision_bytes = ?decision,
        decision_limit = i64::try_from(case.limits.decision())?,
        reserved_records = ?transaction.map(|transaction| transaction.records),
        reserved_bytes = ?transaction.map(|transaction| transaction.bytes),
        transaction = ?transaction.map(|transaction| transaction.duration),
        ordinary_delay = ?observed.delay,
        control_delay = ?observed.control,
        rss_before_kib = i64::try_from(before)?,
        rss_open_kib = i64::try_from(open)?,
        rss_after_kib = i64::try_from(after)?,
        row_writes = i64::try_from(observed.log.writes.len())?,
        row_reads = i64::try_from(observed.log.reads)?,
        "large-call workload"
    );
    Ok(())
}
