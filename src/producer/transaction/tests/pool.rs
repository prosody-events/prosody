//! Leases respect the pool size, the partition request limit, ownership,
//! cancellation and client capacity, which a transaction of several runs
//! joins.

use super::{Call, Owner, Script, Scripts, config, pool, record};
use crate::Topic;
use crate::decision::limits::Budget;
use crate::producer::transaction::{CapacityError, Lease, LeaseError, SendError, Transactions};
use color_eyre::Result;
use color_eyre::eyre::bail;
use futures::future::join_all;
use futures::poll;
use quickcheck_macros::quickcheck;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::task::Poll;
use tokio::runtime::Builder;

/// With a pool of N, N + 1 ready partitions get N leases, and the last one
/// waits. A revoked waiter stops at once and leaves the others intact. A
/// commit frees its producer for the next waiter, which reuses it.
///
/// Falsify: build the pool without `max_size`, or ignore `revoked` while the
/// request waits.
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
/// Falsify: skip the request lock in `checkout`, or drop the lease without
/// an abort.
#[tokio::test]
async fn one_request_per_partition() -> Result<()> {
    let script = Arc::new(Script::default());
    let transactions = pool(2, &script)?;
    let requester = transactions.requester(Owner::default());

    let lease = requester.begin(transactions.reserve(&[]).await?).await?;
    let mut second = pin!(requester.begin(transactions.reserve(&[]).await?));
    assert!(poll!(second.as_mut()).is_pending(), "a second request ran");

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

/// Two runs of one partition share one transaction, and each run holds its
/// capacity until the transaction ends, by commit or by abort. Run A requests
/// a lease while the only producer is busy. Run B reserves while A waits, and
/// the lease joins its reservation after checkout. A batch larger than the
/// whole capacity fails at once, and a send larger than its reservation fails.
///
/// Falsify: hold no permits in a reservation, drop the joined permits or skip
/// the joined budget in `Reservation::join`, or skip the size check of
/// `consume`.
#[quickcheck]
fn joined_reservations_hold_capacity_until_the_end(commit: bool) -> Result<()> {
    let runtime = Builder::new_current_thread().enable_time().build()?;
    runtime.block_on(async {
        let script = Arc::new(Script::default());
        let capacity = Budget {
            records: 2,
            bytes: 128,
        };
        let transactions = Transactions::new(Scripts(script.clone()), config(1, capacity))?;
        let topic = Topic::from("orders");
        let batch = [record(topic, "a", Some(8)), record(topic, "b", None)];
        let (a, b) = batch.split_at(1);

        let oversized = transactions.reserve(&[record(topic, "c", Some(128))]).await;
        assert!(
            matches!(oversized, Err(CapacityError::Exceeded)),
            "{:?}",
            oversized.as_ref().err()
        );

        let busy = transactions
            .requester(Owner::default())
            .begin(transactions.reserve(&[]).await?)
            .await?;
        let requester = transactions.requester(Owner::default());
        let mut waiting = pin!(requester.begin(transactions.reserve(a).await?));
        assert!(poll!(waiting.as_mut()).is_pending(), "run A did not wait");
        let reservation = transactions.reserve(b).await?;

        let Err(unreserved) = busy.send(a).await else {
            bail!("a send exceeded its reservation");
        };
        assert!(
            matches!(unreserved.error, SendError::Unreserved),
            "{unreserved:?}"
        );
        unreserved.abort().await?;

        let mut lease = waiting.await?;
        lease.join(reservation);
        let late = [record(topic, "c", None)];
        let mut full = pin!(transactions.reserve(&late));
        assert!(poll!(full.as_mut()).is_pending(), "capacity ran over");
        let (lease, _) = lease.send(&batch).await.map_err(|failed| failed.error)?;
        assert!(poll!(full.as_mut()).is_pending(), "the send freed capacity");

        if commit {
            lease.commit().await?;
        } else {
            lease.abort().await?;
        }
        let Poll::Ready(reservation) = poll!(full.as_mut()) else {
            bail!("the end kept its capacity");
        };
        reservation?;
        Ok(())
    })
}

async fn commit_all<I: IntoIterator<Item = Lease<Scripts>>>(leases: I) -> Result<()> {
    for lease in leases {
        lease.commit().await?;
    }
    Ok(())
}
