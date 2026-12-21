//! Leases respect the pool size, the partition request limit, ownership,
//! cancellation and client capacity, which a transaction of several runs
//! joins.

use super::{
    Call, Owner, SOURCE, Script, Scripts, config, in_call_order, pool, record, remote_context,
    traced,
};
use crate::Topic;
use crate::decision::limits::Budget;
use crate::producer::transaction::{CapacityError, Lease, LeaseError, SendError, Transactions};
use color_eyre::Result;
use color_eyre::eyre::{bail, ensure, eyre};
use futures::future::join_all;
use futures::{FutureExt, poll};
use quickcheck::{Arbitrary, Gen};
use quickcheck_macros::quickcheck;
use std::iter::once;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tokio::runtime::Builder;
use tokio::time::timeout;
use tracing::info_span;
use tracing_opentelemetry::OpenTelemetrySpanExt;

/// The longest wait for a release on a blocking thread. It only stops a hung
/// test.
const HANG: Duration = Duration::from_secs(30);

/// How a joined transaction ends.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum End {
    Commit,
    Abort,
    /// The producer queue refuses the last record, and the lease aborts.
    Full,
    /// The lease drops without an end.
    Drop,
}

impl Arbitrary for End {
    fn arbitrary(g: &mut Gen) -> Self {
        let ends = [End::Commit, End::Abort, End::Full, End::Drop];
        g.choose(&ends).copied().unwrap_or(End::Commit)
    }
}

/// With a pool of N, N + 1 ready partitions get N leases, and the last one
/// waits. A revoked waiter stops at once and leaves the others intact. A
/// commit frees its producer for the next waiter, which reuses it.
///
/// Falsify: build the pool and its permits without the size, or ignore
/// `revoked` while the request waits.
#[quickcheck]
fn leases_never_exceed_the_pool(size: u8, revoke: bool) -> Result<()> {
    let size = u16::from(size % 4) + 1;
    let runtime = Builder::new_current_thread().enable_time().build()?;
    runtime.block_on(async {
        let script = Arc::new(Script::default());
        let transactions = pool(size, &script)?;
        let owners = (0..=size).map(|_| Owner::default()).collect::<Vec<_>>();
        let requesters = owners
            .iter()
            .map(|owner| transactions.requester(owner.clone()))
            .collect::<Vec<_>>();
        let Some((waiter, granted)) = requesters.split_last() else {
            bail!("no requesters");
        };

        let leases = join_all(granted.iter().map(|requester| async {
            let reservation = transactions.reserve(&[]).await?;
            Ok::<_, color_eyre::Report>(requester.begin(reservation).await?)
        }))
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()?;
        let mut waiting = pin!(waiter.begin(transactions.reserve(&[]).await?));
        assert!(
            poll!(waiting.as_mut()).is_pending(),
            "lease N + 1 did not wait"
        );
        assert_eq!(
            transactions.pool.status().waiting,
            1,
            "lease N + 1 did not wait in the pool"
        );
        assert_eq!(script.created(), usize::from(size), "the pool grew past N");

        if revoke {
            owners[usize::from(size)].revoked.cancel();
            let revoked = waiting.await;
            assert!(
                matches!(revoked, Err(LeaseError::Revoked)),
                "{:?}",
                revoked.as_ref().err()
            );
            commit_all(leases).await?;
        } else {
            let mut leases = leases.into_iter();
            if let Some(lease) = leases.next() {
                lease.commit().await?;
            }
            waiting.await?.commit().await?;
            commit_all(leases).await?;
        }
        assert_eq!(
            script.created(),
            usize::from(size),
            "a commit lost its producer"
        );
        Ok(())
    })
}

/// A partition makes one request at a time, even with free producers. A
/// lease that drops without an end aborts on the same producer, which then
/// serves the next request.
///
/// Falsify: skip the request lock in `begin`, or drop the lease without an
/// abort.
#[tokio::test]
async fn one_request_per_partition() -> Result<()> {
    let script = Arc::new(Script::default());
    let transactions = pool(2, &script)?;
    let requester = transactions.requester(Owner::default());

    let lease = requester.begin(transactions.reserve(&[]).await?).await?;
    let mut second = pin!(requester.begin(transactions.reserve(&[]).await?));
    assert!(poll!(second.as_mut()).is_pending(), "a second request ran");
    assert_eq!(
        transactions.pool.status().waiting,
        0,
        "a second request reached the pool"
    );

    drop(lease);
    second.await?.commit().await?;
    assert_eq!(script.created(), 1, "the dropped lease lost its producer");
    let calls = [Call::Begin, Call::Abort, Call::Begin, Call::Commit];
    assert_eq!(script.calls_of(0), calls);
    Ok(())
}

/// A request checks ownership after checkout. A lost partition gets no lease,
/// and its producer returns idle for the next owner.
///
/// Falsify: remove the ownership check in `checkout`.
#[tokio::test]
async fn checkout_rechecks_ownership() -> Result<()> {
    let script = Arc::new(Script::default());
    let transactions = pool(1, &script)?;
    let lost = Owner::default();
    lost.lost.store(true, Ordering::SeqCst);

    let refused = transactions
        .requester(lost)
        .begin(transactions.reserve(&[]).await?)
        .await;
    assert!(
        matches!(refused, Err(LeaseError::Revoked)),
        "{:?}",
        refused.as_ref().err()
    );
    let requester = transactions.requester(Owner::default());
    requester
        .begin(transactions.reserve(&[]).await?)
        .await?
        .commit()
        .await?;
    assert_eq!(
        script.created(),
        1,
        "the refused checkout lost its producer"
    );
    assert_eq!(script.calls_of(0), [Call::Begin, Call::Commit]);
    Ok(())
}

/// The runs of one partition share one transaction, and each run holds its
/// capacity until the transaction ends, for each [`End`].
///
/// Falsify: grow the pool past its size, hold no permits in a reservation,
/// reserve more than the records of a run, admit past the capacity, drop the
/// joined permits or skip the joined budget in `Reservation::join`, skip the
/// size check of `consume`, or keep a reservation after the end.
#[quickcheck]
fn joined_reservations_hold_capacity_until_the_end(
    runs: Vec<Vec<Option<u8>>>,
    end: End,
) -> Result<()> {
    // At most four runs of three records. Run A has at least one record, so
    // a send without its reservation fails.
    let mut runs = runs
        .into_iter()
        .take(4)
        .map(|run| {
            run.into_iter()
                .take(3)
                .map(|size| size.map(usize::from))
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    runs.resize_with(runs.len().max(2), Vec::new);
    runs[0].push(Some(8));

    let runtime = Builder::new_current_thread().enable_time().build()?;
    runtime.block_on(joined(&runs, 64 * 1024, end))
}

/// Joins `runs` into one transaction that fills a capacity of their records
/// and `bytes`, and ends it by `end`.
///
/// Run A requests a lease while the only producer is busy, and the other
/// runs reserve while A waits. Each run reserves only its own records at
/// once, and the lease joins the reservations after checkout. A batch larger
/// than the whole capacity fails at once, a send larger than its reservation
/// fails, and one more record waits until the end. The send keeps call
/// order.
pub(super) async fn joined(runs: &[Vec<Option<usize>>], bytes: usize, end: End) -> Result<()> {
    let topic = Topic::from("orders");
    let mut batch = Vec::new();
    let mut ends = Vec::with_capacity(runs.len());
    for (i, run) in runs.iter().enumerate() {
        for (j, size) in run.iter().enumerate() {
            batch.push(record(topic, &format!("r{i}-{j}"), *size));
        }
        ends.push(batch.len());
    }
    let run = |i: usize| &batch[if i == 0 { 0 } else { ends[i - 1] }..ends[i]];

    let script = Arc::new(Script {
        refuse: (end == End::Full).then_some(batch.len() - 1),
        ..Script::default()
    });
    let capacity = Budget {
        records: batch.len(),
        bytes,
    };
    let transactions = Transactions::new(Scripts(script.clone()), config(1, capacity))?;

    // A batch one byte or one record over the whole capacity fails at once.
    let bytes_over = [record(topic, "c", Some(capacity.bytes))];
    let records_over = (0..=batch.len())
        .map(|n| record(topic, &format!("o{n}"), None))
        .collect::<Vec<_>>();
    for over in [&bytes_over[..], &records_over[..]] {
        ensure!(
            matches!(
                transactions.reserve(over).now_or_never(),
                Some(Err(CapacityError::Exceeded))
            ),
            "a batch of {} records over the capacity did not fail at once",
            over.len()
        );
    }

    let busy = transactions
        .requester(Owner::default())
        .begin(transactions.reserve(&[]).await?)
        .await?;
    let reserve = |i: usize| match transactions.reserve(run(i)).now_or_never() {
        Some(reservation) => Ok(reservation?),
        None => Err(eyre!("run {i} reserved more than its records")),
    };
    let requester = transactions.requester(Owner::default());
    let mut waiting = pin!(requester.begin(reserve(0)?));
    ensure!(poll!(waiting.as_mut()).is_pending(), "run A got a lease");
    ensure!(
        transactions.pool.status().waiting == 1,
        "run A did not wait for the producer"
    );
    let reservations = (1..runs.len()).map(reserve).collect::<Result<Vec<_>>>()?;

    let Err(unreserved) = busy.send(run(0), drop).await else {
        bail!("a send exceeded its reservation");
    };
    let (error, aborted) = unreserved.abort().await;
    ensure!(matches!(error, SendError::Unreserved), "{error:?}");
    aborted?;

    let mut lease = waiting.await?;
    ensure!(script.created() == 1, "run A did not wait for the producer");
    for reservation in reservations {
        lease.join(reservation);
    }
    let late = [record(topic, "c", None)];
    let mut full = pin!(transactions.reserve(&late));
    ensure!(poll!(full.as_mut()).is_pending(), "capacity ran over");

    let mut coordinates = Vec::with_capacity(batch.len());
    let sent = lease.send(&batch, |placed| coordinates.push(placed)).await;
    match (end, sent) {
        (End::Full, Err(failed)) if matches!(failed.error, SendError::Kafka(_)) => {
            failed.abort().await.1?;
        }
        (End::Commit | End::Abort | End::Drop, Ok(lease)) => {
            ensure!(
                in_call_order(&batch, &coordinates),
                "the slots left call order"
            );
            ensure!(poll!(full.as_mut()).is_pending(), "the send freed capacity");
            match end {
                End::Commit => lease.commit().await?,
                End::Abort => lease.abort().await?,
                End::Full | End::Drop => drop(lease),
            }
        }
        (_, outcome) => bail!("the send ended with {:?}", outcome.err()),
    }

    // A dropped lease aborts on a blocking thread and releases after it.
    let released = if end == End::Drop {
        timeout(HANG, full).await.is_ok()
    } else {
        poll!(full.as_mut()).is_ready()
    };
    ensure!(released, "the end kept its capacity");
    Ok(())
}

/// A reservation fits at the byte limit and fails one byte over it. Each
/// record counts its key, its value and all its headers. The first record is
/// a tombstone in a call with a remote parent, a trace state and baggage.
///
/// Falsify: measure a reservation by its key, value and identity only.
#[quickcheck]
fn reservations_fit_at_the_byte_limit(
    sizes: Vec<Option<u8>>,
    state: u8,
    baggage: Vec<String>,
) -> Result<()> {
    let topic = Topic::from("orders");
    let baggage = baggage.into_iter().take(4).collect::<Vec<_>>();
    let parent = remote_context(state, &baggage)?;
    let mut records = Vec::new();
    traced(|| {
        let call = info_span!("call");
        call.set_parent(parent)?;
        records = call.in_scope(|| {
            once(None)
                .chain(sizes.into_iter().take(4))
                .enumerate()
                .map(|(n, size)| record(topic, &format!("k{n}"), size.map(usize::from)))
                .collect::<Vec<_>>()
        });
        Ok(())
    })?;
    let bytes = records
        .iter()
        .map(|record| record.bytes(SOURCE))
        .sum::<usize>();

    let runtime = Builder::new_current_thread().enable_time().build()?;
    runtime.block_on(async {
        let script = Arc::new(Script::default());
        let over = Budget {
            records: records.len(),
            bytes: bytes - 1,
        };
        let refused = Transactions::new(Scripts(script.clone()), config(1, over))?
            .reserve(&records)
            .await;
        ensure!(
            matches!(refused, Err(CapacityError::Exceeded)),
            "a reservation one byte over the limit gave {:?}, not Exceeded",
            refused.as_ref().err()
        );

        let limit = Budget {
            records: records.len(),
            bytes,
        };
        let transactions = Transactions::new(Scripts(script), config(1, limit))?;
        let lease = transactions
            .requester(Owner::default())
            .begin(transactions.reserve(&records).await?)
            .await?;
        let lease = lease
            .send(&records, drop)
            .await
            .map_err(|failed| failed.error)?;
        lease.commit().await?;
        Ok(())
    })
}

async fn commit_all<I: IntoIterator<Item = Lease<Scripts>>>(leases: I) -> Result<()> {
    for lease in leases {
        lease.commit().await?;
    }
    Ok(())
}
