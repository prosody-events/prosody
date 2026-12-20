//! Client capacity at the bounds of a large call: `max(8192, R)` records and
//! `max(64 MiB, S)` bytes for a call limit of R records and S bytes.

use super::{Owner, PARTITIONS, SOURCE, Script, Scripts, config, partition_of, record};
use crate::decision::limits::{Budget, CLIENT, Limits, TRANSACTION};
use crate::producer::transaction::{CapacityError, SendError, Transactions};
use crate::{Offset, Topic};
use color_eyre::Result;
use color_eyre::eyre::{WrapErr, bail, ensure};
use futures::{FutureExt, poll};
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;
use tokio::runtime::Builder;
use tokio::time::timeout;

/// The call limits around the record floor of the client, from the least
/// call limit to the candidate maximum.
const CALLS: [usize; 6] = [TRANSACTION.records, 8_191, 8_192, 8_193, 10_000, 16_384];

/// The longest wait for a released reservation. It only stops a hung test.
const HANG: Duration = Duration::from_secs(30);

/// How the transaction of the whole capacity ends.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum End {
    Commit,
    Abort,
    /// The producer queue refuses the last record, and the lease aborts.
    Full,
    /// The lease drops without an end.
    Cancel,
}

/// For each call limit R, the client holds `max(8192, R)` records. A run
/// reserves its actual records, so a small call leaves room for the rest.
/// The whole capacity fits, and one more record fails at once. A smaller
/// waiter waits while the capacity is full, and gets it after the end:
/// commit, abort, a full producer queue, or a dropped lease. The send keeps
/// the slots in call order.
///
/// Falsify: reserve the call limit for each run, drop the record floor or
/// the whole call from [`Limits::queue`], admit past the capacity, or keep the
/// reservation after the end.
#[test]
fn large_calls_hold_actual_records() -> Result<()> {
    for call in CALLS {
        for end in [End::Commit, End::Abort, End::Full, End::Cancel] {
            let runtime = Builder::new_current_thread().enable_time().build()?;
            runtime
                .block_on(hold(call, end))
                .wrap_err_with(|| format!("call {call}, {end:?}"))?;
        }
    }
    Ok(())
}

/// For each call limit S around the byte floor, the client holds
/// `max(64 MiB, S)` bytes. One record of exactly that size fits, and one
/// byte more fails at once.
///
/// Falsify: drop the byte floor or the whole call from [`Limits::queue`].
#[tokio::test]
async fn large_calls_hold_actual_bytes() -> Result<()> {
    let topic = Topic::from("orders");
    let headers = record(topic, "k", Some(0)).bytes(SOURCE);
    for call in [CLIENT.bytes - 1, CLIENT.bytes, CLIENT.bytes + 1] {
        let limit = Limits::new(Budget {
            records: TRANSACTION.records,
            bytes: call,
        })?
        .queue();
        ensure!(limit.bytes == call.max(CLIENT.bytes), "call {call}");
        let transactions = Transactions::new(Scripts(Arc::default()), config(1, limit))?;

        let fits = [record(topic, "k", Some(limit.bytes - headers))];
        ensure!(fits[0].bytes(SOURCE) == limit.bytes, "call {call}");
        ensure!(
            matches!(transactions.reserve(&fits).now_or_never(), Some(Ok(_))),
            "call {call}: a record at the limit waited"
        );
        let over = [record(topic, "k", Some(limit.bytes - headers + 1))];
        let refused = transactions.reserve(&over).await;
        ensure!(
            matches!(refused, Err(CapacityError::Exceeded)),
            "call {call}: a record over the limit got {:?}",
            refused.err()
        );
    }
    Ok(())
}

/// Fills the capacity of a client with call limit `call`, and ends its
/// transaction by `end`.
async fn hold(call: usize, end: End) -> Result<()> {
    let limit = Limits::new(Budget {
        records: call,
        bytes: TRANSACTION.bytes,
    })?
    .queue();
    ensure!(
        limit.records == call.max(CLIENT.records),
        "the record bound"
    );
    let script = Arc::new(Script {
        refuse: (end == End::Full).then_some(limit.records - 1),
        ..Script::default()
    });
    let transactions = Transactions::new(Scripts(script), config(1, limit))?;
    let topic = Topic::from("orders");
    let all = (0..=limit.records)
        .map(|n| record(topic, &format!("k{n}"), None))
        .collect::<Vec<_>>();
    let whole = &all[..limit.records];

    let Some(Ok(one)) = transactions.reserve(&whole[..1]).now_or_never() else {
        bail!("a one-record run waited");
    };
    let Some(Ok(rest)) = transactions.reserve(&whole[1..]).now_or_never() else {
        bail!("a small run held more than its records");
    };
    let mut past = Box::pin(transactions.reserve(&whole[..1]));
    ensure!(
        poll!(past.as_mut()).is_pending(),
        "admission passed the capacity"
    );
    drop((one, rest, past));

    let refused = transactions.reserve(&all).await;
    ensure!(
        matches!(refused, Err(CapacityError::Exceeded)),
        "one record over the capacity got {:?}",
        refused.err()
    );
    let Some(Ok(reservation)) = transactions.reserve(whole).now_or_never() else {
        bail!("the whole capacity waited");
    };
    let mut waiter = pin!(transactions.reserve(&whole[..1]));
    ensure!(
        poll!(waiter.as_mut()).is_pending(),
        "a waiter passed the capacity"
    );

    let lease = transactions
        .requester(Owner::default())
        .begin(reservation)
        .await?;
    match (end, lease.send(whole).await) {
        (End::Commit, Ok((lease, coordinates))) => {
            let mut next = [0 as Offset; PARTITIONS];
            let ordered = whole.iter().zip(&coordinates).all(|(record, placed)| {
                let partition = partition_of(&record.key);
                let offset = next[partition];
                next[partition] += 1;
                placed.partition() == partition as i32 && placed.offset() == offset
            });
            ensure!(
                ordered && coordinates.len() == whole.len(),
                "the slots left call order"
            );
            ensure!(
                poll!(waiter.as_mut()).is_pending(),
                "the send freed capacity"
            );
            lease.commit().await?;
        }
        (End::Abort, Ok((lease, _))) => lease.abort().await?,
        (End::Cancel, Ok((lease, _))) => drop(lease),
        (End::Full, Err(failed)) if matches!(failed.error, SendError::Kafka(_)) => {
            failed.abort().await?;
        }
        (_, outcome) => bail!("the send ended with {:?}", outcome.err()),
    }
    // A dropped lease aborts on a blocking thread, and releases after it.
    let released = if end == End::Cancel {
        timeout(HANG, waiter.as_mut()).await.is_ok()
    } else {
        poll!(waiter.as_mut()).is_ready()
    };
    ensure!(released, "the end kept its reservation");
    Ok(())
}
