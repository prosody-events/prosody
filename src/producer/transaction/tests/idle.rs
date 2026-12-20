//! Idle producers leave the pool, so it shrinks to zero, and it creates
//! producers again on demand. A producer that leaves counts against the pool
//! size until it has closed.

use super::{Owner, Script, pool};
use crate::producer::transaction::member::IDLE;
use color_eyre::Result;
use futures::future::join_all;
use futures::poll;
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::sleep;

/// After a burst, steady traffic reuses the most recently returned producer,
/// and the others expire. Without traffic, the last one expires too, and the
/// next request creates a new producer.
///
/// Paused time drives the scans. Each wait advances the clock past a scan.
///
/// Falsify: queue the pool in FIFO order, keep every slot in the scan, or
/// record no time when a producer returns.
#[tokio::test(start_paused = true)]
async fn idle_producers_expire_after_a_burst() -> Result<()> {
    let script = Arc::new(Script::default());
    let transactions = pool(3, &script)?;
    let requesters = (0_u8..3)
        .map(|_| transactions.requester(Owner::default()))
        .collect::<Vec<_>>();
    let status = || transactions.pool.status();

    let burst = join_all(requesters.iter().map(|requester| async {
        let reservation = transactions.reserve(&[]).await?;
        Ok::<_, color_eyre::Report>(requester.begin(reservation).await?)
    }))
    .await;
    for lease in burst {
        lease?.commit().await?;
    }
    assert_eq!(status().size, 3, "the burst did not fill the pool");

    let steady = IDLE + Duration::from_mins(2);
    let mut elapsed = Duration::ZERO;
    while elapsed < steady {
        let lease = requesters[0]
            .begin(transactions.reserve(&[]).await?)
            .await?;
        lease.commit().await?;
        sleep(Duration::from_secs(30)).await;
        elapsed += Duration::from_secs(30);
    }
    assert_eq!(status().size, 1, "steady traffic kept the idle producers");
    assert_eq!(script.created(), 3, "steady traffic created a producer");

    sleep(IDLE + Duration::from_mins(2)).await;
    assert_eq!(status().size, 0, "the pool did not shrink to zero");

    let lease = requesters[1]
        .begin(transactions.reserve(&[]).await?)
        .await?;
    lease.commit().await?;
    assert_eq!(
        script.created(),
        4,
        "the empty pool did not create a producer"
    );
    assert_eq!(status().size, 1);
    Ok(())
}

/// A producer that the scan removes keeps its place in the pool until it has
/// closed. A request during the close waits, and then creates a producer.
///
/// Paused time drives the scan.
///
/// Falsify: create a producer without a permit, or release the permit before
/// the producer closes.
#[tokio::test(start_paused = true)]
async fn closing_producers_keep_their_place() -> Result<()> {
    let script = Arc::new(Script::default());
    let transactions = pool(1, &script)?;
    let requester = transactions.requester(Owner::default());
    requester
        .begin(transactions.reserve(&[]).await?)
        .await?
        .commit()
        .await?;

    let close = script.close.write().await;
    script.closing.notified().await;
    assert_eq!(
        transactions.pool.status().size,
        0,
        "the scan kept the producer"
    );
    assert_eq!(
        transactions.pool.manager().producers.available_permits(),
        0,
        "a closing producer left its place"
    );

    let mut next = pin!(requester.begin(transactions.reserve(&[]).await?));
    drop(poll!(next.as_mut()));
    drop(close);
    next.await?.commit().await?;
    assert_eq!(script.created(), 2, "the request reused a closed producer");
    Ok(())
}
