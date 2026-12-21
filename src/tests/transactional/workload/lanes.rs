//! Checks of many source partitions that share the producers of one client.
//!
//! Each run writes one `tx-workload` line with the p50 and p99 of the wait
//! for a producer and queue room, the transaction time, and the visibility of
//! each lane. The numbers of a local run are rehearsal data only.

use super::contention::{Contended, contend, quantile};
use super::member::End;
use super::{REQUIRED, emit};
use crate::decision::limits::{Budget, TRANSACTION};
use crate::test_util::TEST_RUNTIME;
use crate::tracing::init_test_logging;
use color_eyre::eyre::{Result, ensure};
use std::collections::BTreeSet;
use std::num::NonZeroU16;
use std::time::Duration;

/// The source partitions of the lease comparison. With 100 lanes, the
/// nearest-rank p99 is the second largest value, not the maximum.
const LANES: usize = 100;

/// The outputs of each call of the lease comparison. All lanes together fit
/// in the client queue, so a lane waits only for a producer.
const RECORDS: usize = 64;

/// The lanes of the saturated run that fill the queue with full calls.
const FILLERS: usize = 8;

/// A hundred source partitions share one, two, and then four producers. Every
/// call publishes once in its own transaction, and every source commits.
///
/// Falsify: abort every transaction in place of its commit.
#[test]
fn many_partitions_share_one_two_and_four_leases() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        for leases in [1_u16, 2, 4] {
            let leases = NonZeroU16::new(leases).unwrap_or(NonZeroU16::MIN);
            let lanes = [RECORDS; LANES];
            let contended = Box::pin(contend(leases, TRANSACTION, &lanes)).await?;
            report("contention", leases, TRANSACTION, &lanes, &contended)?;
            progressed(&lanes, &contended)?;
        }
        Ok(())
    })
}

/// Eight partitions fill the client queue with full calls while a call of
/// 10,000 records waits for room. The large call then publishes in one
/// transaction, and every other call progresses.
///
/// Falsify: never release the queue room of a committed transaction.
#[test]
fn a_large_call_admits_after_other_partitions_fill_the_queue() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        let leases = NonZeroU16::new(4).unwrap_or(NonZeroU16::MIN);
        let mut lanes = vec![TRANSACTION.records; FILLERS];
        lanes.push(REQUIRED.records);
        let contended = Box::pin(contend(leases, REQUIRED, &lanes)).await?;
        report("saturated", leases, REQUIRED, &lanes, &contended)?;
        progressed(&lanes, &contended)
    })
}

/// Checks that each lane of `lanes` published its call once, in one
/// committed transaction, and committed its source.
fn progressed(lanes: &[usize], contended: &Contended) -> Result<()> {
    ensure!(
        contended.calls == lanes.len(),
        "the handlers ran {} times for {} lanes",
        contended.calls,
        lanes.len()
    );
    let mut ended = (contended.transactions.iter())
        .map(|transaction| (transaction.end, transaction.records))
        .collect::<Vec<_>>();
    let mut expected = lanes
        .iter()
        .map(|&records| (End::Committed, records))
        .collect::<Vec<_>>();
    ended.sort_unstable_by_key(|&(_, records)| records);
    expected.sort_unstable_by_key(|&(_, records)| records);
    ensure!(
        ended == expected,
        "the transactions were {:?}, not one committed transaction per lane",
        contended.transactions
    );
    let keys = (contended.read.iter())
        .map(|seen| seen.key.as_str())
        .collect::<BTreeSet<_>>();
    let total = lanes.iter().sum::<usize>();
    ensure!(
        keys.len() == total && contended.read.len() == total,
        "the reader saw {} records with {} keys, not {total}",
        contended.read.len(),
        keys.len()
    );
    ensure!(
        contended.sources.iter().all(|source| *source == Some(0)),
        "a source did not commit: {:?}",
        contended.sources
    );
    Ok(())
}

/// Writes the measurements of one run.
fn report(
    outcome: &str,
    leases: NonZeroU16,
    call: Budget,
    lanes: &[usize],
    contended: &Contended,
) -> Result<()> {
    let durations = (contended.transactions.iter())
        .map(|transaction| transaction.duration)
        .collect::<Vec<_>>();
    let micros = |values: &[Duration], q| quantile(values, q).as_micros().to_string();
    emit(&[
        ("outcome", outcome.to_owned()),
        ("leases", leases.to_string()),
        ("lanes", lanes.len().to_string()),
        ("records", lanes.iter().sum::<usize>().to_string()),
        (
            "largest_call",
            lanes.iter().max().copied().unwrap_or(0).to_string(),
        ),
        ("limit_records", call.records.to_string()),
        ("transactions", contended.transactions.len().to_string()),
        ("wait_p50_us", micros(&contended.waits, 50)),
        ("wait_p99_us", micros(&contended.waits, 99)),
        ("transaction_p50_us", micros(&durations, 50)),
        ("transaction_p99_us", micros(&durations, 99)),
        ("visible_p50_us", micros(&contended.visible, 50)),
        ("visible_p99_us", micros(&contended.visible, 99)),
    ])
}
