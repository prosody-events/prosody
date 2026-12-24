//! The release checks of large calls, over the memory decision store and the
//! broker of `docker-compose.yaml`.
//!
//! Each run writes one `tx-workload` line of measurements on stdout. The
//! nextest configuration shows the output of these tests, so CI logs keep it.
//! The numbers of a local run are rehearsal data only: they cannot set a
//! supported limit.

use super::dispatch::{Fault, Observed, output_key, run};
use super::member::End;
use super::reader::Seen;
use super::resend::{exactly_once, resend};
use super::{Case, emit};
use crate::decision::store::{MemoryDecisionStore, Pending};
use crate::decision::{Decision, RecordFingerprint};
use crate::loader::KafkaProof;
use crate::record::RecordId;
use crate::test_util::TEST_RUNTIME;
use crate::tracing::init_test_logging;
use bytes::Bytes;
use color_eyre::eyre::{Result, bail, ensure, eyre};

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
        let observed = run(case, MemoryDecisionStore::default(), Fault::None).await?;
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
        let observed = run(case, MemoryDecisionStore::default(), Fault::Abort).await?;
        report("aborted", case, &observed)?;
        kept(case, &observed, End::Injected)
    })
}

/// A transaction that outlives its timeout while a promotion holds is
/// aborted by the broker after the decision. The broker abort lets the
/// ordinary record through before the commit, so its delay is the wait for
/// the abort. The failed commit then keeps the decision, as the injected
/// abort does. A new owner then proves the abort and resends the batch
/// once.
///
/// Falsify: let the gate open before the broker aborts, so the transaction
/// commits. Or let recovery treat the proven abort as a commit.
#[test]
fn a_transaction_timeout_after_the_decision_keeps_the_decision() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        let case = Case::TARGET;
        let observed = run(case, MemoryDecisionStore::default(), Fault::Timeout).await?;
        report("expired", case, &observed)?;
        kept(case, &observed, End::Failed)?;

        let store = MemoryDecisionStore::default();
        let prover = KafkaProof::test(case.limits()?)?;
        let resent = Box::pin(resend(case, store, prover, Fault::Timeout)).await?;
        exactly_once(case, &resent, End::Failed)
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
        let observed = run(case, MemoryDecisionStore::default(), Fault::None).await?;
        report("rejected", case, &observed)?;
        rejected(&observed)
    })
}

/// One call with 10,000 or 16,384 small outputs publishes in
/// one transaction under one decision, and a broker abort after the decision
/// keeps that decision. One record over the call limit fails before the
/// decision.
#[test]
fn a_full_call_publishes_in_one_transaction() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        for case in Case::large() {
            let observed = Box::pin(run(case, MemoryDecisionStore::default(), Fault::None)).await?;
            report("published", case, &observed)?;
            published(case, &observed)?;

            let observed =
                Box::pin(run(case, MemoryDecisionStore::default(), Fault::Abort)).await?;
            report("aborted", case, &observed)?;
            kept(case, &observed, End::Injected)?;

            let over = Case {
                records: case.records + 1,
                ..case
            };
            let observed = Box::pin(run(over, MemoryDecisionStore::default(), Fault::None)).await?;
            report("rejected", over, &observed)?;
            rejected(&observed)?;
        }
        Ok(())
    })
}

/// The candidate maximum: 12,000 small outputs, and 16,384 outputs of close
/// to 16 MiB together, each publish in one transaction under the candidate
/// limit.
#[test]
fn the_candidate_maximum_publishes_in_one_transaction() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        for case in [Case::BETWEEN, Case::CORNER] {
            let observed = Box::pin(run(case, MemoryDecisionStore::default(), Fault::None)).await?;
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
    outputs(case, &decision, &observed.outputs)?;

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
/// decision. The transaction ended as `end`.
fn kept(case: Case, observed: &Observed, end: End) -> Result<()> {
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
        observed.pending == Pending::Decided(Box::new(decision)),
        "the row does not keep the decision"
    );
    ensure!(
        observed.log.writes.len() == 2,
        "the row took {} writes, not the idle row and the decision",
        observed.log.writes.len()
    );
    transaction(case, observed, end)?;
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
    let limits = case.limits()?;
    let limit = limits.decision();
    ensure!(
        bytes.len() <= limit,
        "the decision has {} bytes, over the limit of {limit}",
        bytes.len()
    );
    Ok(Decision::decode(bytes.clone(), limits)?)
}

/// Checks that `read` shows each output of `case` once, in call order, at the
/// offset and with the fingerprint that `decision` names.
pub(super) fn outputs(case: Case, decision: &Decision, read: &[Seen]) -> Result<()> {
    let [run] = decision.runs() else {
        bail!("the decision has {} runs", decision.runs().len());
    };
    ensure!(
        run.outputs.len() == case.records && read.len() == case.records,
        "the decision names {} outputs, and the reader saw {} of {}",
        run.outputs.len(),
        read.len(),
        case.records
    );
    for (n, (output, seen)) in run.outputs.iter().zip(read).enumerate() {
        let id = seen
            .id
            .as_deref()
            .ok_or_else(|| eyre!("{} has no id", seen.key))?;
        ensure!(
            seen.key == output_key(0, n)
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

/// Writes the measurements of `observed` as one line on stdout, which CI
/// keeps. Each field is `key=value` with a stable key. Bytes are bytes, times
/// are microseconds, and memory is KiB. A missing value is `-`.
fn report(outcome: &str, case: Case, observed: &Observed) -> Result<()> {
    let transaction = observed.transactions.first();
    let [before, open, after] = observed.rss;
    let fields = [
        ("outcome", outcome.to_owned()),
        ("records", case.records.to_string()),
        ("pad", case.pad.to_string()),
        ("limit_records", case.call.records.to_string()),
        ("limit_bytes", case.call.bytes.to_string()),
        (
            "decision_bytes",
            value(observed.log.decisions().map(Bytes::len).max()),
        ),
        ("decision_limit", case.limits()?.decision().to_string()),
        (
            "reserved_records",
            value(transaction.map(|done| done.records)),
        ),
        ("reserved_bytes", value(transaction.map(|done| done.bytes))),
        (
            "transaction_us",
            value(transaction.map(|done| done.duration.as_micros())),
        ),
        (
            "transaction_end",
            value(transaction.map(|done| format!("{:?}", done.end))),
        ),
        ("ordinary_delay_us", observed.delay.as_micros().to_string()),
        ("control_delay_us", observed.control.as_micros().to_string()),
        ("rss_before_kib", before.to_string()),
        ("rss_open_kib", open.to_string()),
        ("rss_after_kib", after.to_string()),
        ("row_writes", observed.log.writes.len().to_string()),
        ("row_reads", observed.log.reads.to_string()),
        ("calls", observed.calls.to_string()),
    ];
    emit(&fields)
}

/// The text of `value`, or `-` when it is missing.
fn value(value: Option<impl ToString>) -> String {
    value.map_or_else(|| "-".to_owned(), |value| value.to_string())
}
