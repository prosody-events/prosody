//! A call that waits for queue room, and whose attempt is then cancelled.
//!
//! The pool lends two producers, so a call waits only for queue room. One
//! lane holds part of the queue while a promotion gate parks it. A call of
//! the full queue then waits, and its attempt is cancelled. The cancel is
//! `Transient`, so retry starts a new attempt, and the cancel then clears.
//! The gate opens, and the new attempt needs the whole queue. It can publish
//! only if the cancelled wait returned the room that it held.

use super::super::fixture::{GUARD, LEDGER};
use super::contention::Lanes;
use super::dispatch::finished;
use super::member::End;
use super::reader::{ORDINARY, Ordinary, Reader, WARM, joined};
use super::{REQUIRED, emit};
use crate::Topic;
use crate::batch::Record;
use crate::consumer::event_context::EventContext;
use crate::decision::limits::TRANSACTION;
use crate::record::RecordId;
use crate::state::StateName;
use crate::state::tests::support::Hold;
use crate::test_util::TEST_RUNTIME;
use crate::test_util::kafka::{create_topic, delete_topic};
use crate::tracing::init_test_logging;
use color_eyre::eyre::{Result, WrapErr, bail, ensure, eyre};
use futures::FutureExt;
use std::collections::BTreeSet;
use std::num::NonZeroU16;
use std::time::Instant;
use tokio::task::{spawn, yield_now};
use tokio::time::timeout;
use uuid::Uuid;

/// The lane that holds part of the queue.
const HOLDER: usize = 0;

/// The lane whose first wait is cancelled.
const WAITER: usize = 1;

/// A cancelled wait for queue room returns the room that it held. The retry
/// of the cancelled call then gets the whole queue and publishes once, in
/// one transaction.
///
/// Falsify: forget the queue room of a cancelled wait.
#[test]
fn a_cancelled_wait_returns_its_queue_room() -> Result<()> {
    init_test_logging();
    TEST_RUNTIME.block_on(async {
        let destination = format!("tx-workload-cancel-{}", Uuid::new_v4());
        create_topic(&destination, 1).await?;
        let checked = Box::pin(cancel_on(&destination)).await;
        delete_topic(&destination).await?;
        checked
    })
}

/// The run of [`a_cancelled_wait_returns_its_queue_room`] on `destination`.
async fn cancel_on(destination: &str) -> Result<()> {
    let reader = Reader::open(destination)?;
    let ordinary = Ordinary::new()?;
    ordinary.send(destination, WARM).await?;
    reader.until(WARM, 1).await?;
    let total = TRANSACTION.records + REQUIRED.records;
    let read = spawn(async move { reader.until(ORDINARY, total + 1).await });

    let leases = NonZeroU16::new(2).unwrap_or(NonZeroU16::MIN);
    let lanes = Lanes::new(leases, REQUIRED, destination)?;
    let gate = lanes.fixture.holds.promotion(&StateName::try_new(LEDGER)?);
    gate.arm(1);

    let holder = lanes.start(HOLDER, TRANSACTION.records).await?;
    held(&gate).await?;

    let waiter = lanes.start(WAITER, REQUIRED.records).await?;
    queued(&lanes, destination).await?;
    let cancelled = Instant::now();
    waiter.cancel.request_cancellation();
    retried(&lanes).await?;
    let stopped = cancelled.elapsed();
    waiter.cancel.uncancel();

    gate.release();
    finished(holder.handle).await?;
    finished(waiter.handle)
        .await
        .wrap_err("the retry of the cancelled call never published")?;

    ordinary.send(destination, ORDINARY).await?;
    let mut read = joined(read).await?;
    read.retain(|seen| seen.key != ORDINARY);
    let sources = [
        holder.tracker.shutdown().await,
        waiter.tracker.shutdown().await,
    ];
    emit(&[
        ("outcome", "cancelled".to_owned()),
        ("records", REQUIRED.records.to_string()),
        ("limit_records", REQUIRED.records.to_string()),
        ("cancel_stop_us", stopped.as_micros().to_string()),
        ("calls", lanes.calls().to_string()),
    ])?;

    let mut ended = (lanes.probe.ended().iter())
        .map(|transaction| (transaction.end, transaction.records))
        .collect::<Vec<_>>();
    ended.sort_unstable_by_key(|&(_, records)| records);
    ensure!(
        ended
            == [
                (End::Committed, TRANSACTION.records),
                (End::Committed, REQUIRED.records)
            ],
        "the transactions were {ended:?}, not one for each lane"
    );
    let keys = read
        .iter()
        .map(|seen| seen.key.as_str())
        .collect::<BTreeSet<_>>();
    ensure!(
        read.len() == total && keys.len() == total,
        "the reader saw {} records with {} keys, not {total}",
        read.len(),
        keys.len()
    );
    ensure!(
        sources == [Some(0), Some(0)],
        "the sources committed {sources:?}, not both lanes"
    );
    Ok(())
}

/// Waits until the holder parks at `gate`, with its queue room reserved.
async fn held(gate: &Hold) -> Result<()> {
    timeout(GUARD, gate.entered())
        .await
        .map_err(|_| eyre!("the holder never reached its promotion"))
}

/// Waits until the cancelled attempt ends and retry calls the handler of the
/// waiter again: the third handler call of the run.
async fn retried(lanes: &Lanes) -> Result<()> {
    let deadline = Instant::now() + GUARD;
    while lanes.calls() < 3 {
        ensure!(
            Instant::now() < deadline,
            "the cancelled call never retried"
        );
        yield_now().await;
    }
    Ok(())
}

/// Waits until a call waits for queue room. The queue is fair, so a reserve
/// of one record waits only behind a call that waits.
async fn queued(lanes: &Lanes, destination: &str) -> Result<()> {
    let record = [Record::new(
        Topic::from(destination),
        "probe",
        Some(Box::default()),
        RecordId::fresh(),
    )];
    let deadline = Instant::now() + GUARD;
    while Instant::now() < deadline {
        match lanes.pool.reserve(&record).now_or_never() {
            None => return Ok(()),
            Some(reserved) => drop(reserved?),
        }
        yield_now().await;
    }
    bail!("no call waited for queue room")
}
