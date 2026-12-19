//! Leases respect the pool size, the partition request limit, ownership,
//! cancellation and client capacity.

use super::{Call, Owner, Script, Scripts, config, pool, record};
use crate::Topic;
use crate::producer::transaction::capacity::Weight;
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
use std::time::Duration;
use tokio::runtime::Builder;
use tokio::time::timeout;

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

/// A caller that stops waiting for a commit does not stop it. The producer
/// stays leased until the commit completes, then returns to the pool.
///
/// Falsify: return the slot to the pool before the commit ends, or run the
/// end inside the returned future.
#[tokio::test]
async fn cancelled_commit_keeps_ownership() -> Result<()> {
    let script = Arc::new(Script::default());
    let transactions = pool(1, &script)?;
    let first = transactions.requester(Owner::default());
    let second = transactions.requester(Owner::default());

    let hold = script.hold.write().await;
    let lease = first.begin(transactions.reserve(&[]).await?).await?;
    let ending = script.ending.notified();
    drop(lease.commit());
    timeout(Duration::from_secs(10), ending).await?;

    let mut next = pin!(second.begin(transactions.reserve(&[]).await?));
    assert!(poll!(next.as_mut()).is_pending(), "a commit lost its lease");
    drop(hold);
    next.await?.commit().await?;
    assert_eq!(
        script.created(),
        1,
        "the cancelled commit lost its producer"
    );
    assert_eq!(
        script.calls_of(0),
        [Call::Begin, Call::Commit, Call::Begin, Call::Commit]
    );
    Ok(())
}

/// A reservation holds client capacity until its transaction ends, by
/// commit or by abort. A batch larger than the whole capacity fails at once,
/// and a send larger than its reservation fails.
///
/// Falsify: release the reservation at begin, or skip the size check of
/// `reserve` or `consume`.
#[tokio::test]
async fn reservations_hold_capacity_until_the_end() -> Result<()> {
    let script = Arc::new(Script::default());
    let capacity = Weight {
        records: 2,
        bytes: 128,
    };
    let transactions = Transactions::new(Scripts(script.clone()), config(2, capacity))?;
    let topic = Topic::from("orders");
    let pair = [record(topic, "a", Some(8)), record(topic, "b", None)];

    let oversized = transactions.reserve(&[record(topic, "c", Some(128))]).await;
    assert!(
        matches!(oversized, Err(CapacityError::Exceeded)),
        "{:?}",
        oversized.as_ref().err()
    );

    let requester = transactions.requester(Owner::default());
    let mut lease = requester
        .begin(transactions.reserve(&pair[..1]).await?)
        .await?;
    let unreserved = lease.send(&pair).await;
    assert!(
        matches!(unreserved, Err(SendError::Unreserved)),
        "{unreserved:?}"
    );
    lease.send(&pair[..1]).await?;

    let mut full = pin!(transactions.reserve(&pair));
    assert!(poll!(full.as_mut()).is_pending(), "capacity ran over");
    lease.abort().await?;
    let Poll::Ready(reservation) = poll!(full.as_mut()) else {
        bail!("the abort kept its capacity");
    };
    reservation?;
    Ok(())
}

async fn commit_all<I: IntoIterator<Item = Lease<Scripts>>>(leases: I) -> Result<()> {
    for lease in leases {
        lease.commit().await?;
    }
    Ok(())
}
