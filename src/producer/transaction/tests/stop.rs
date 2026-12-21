//! A checkout that stops at any point keeps the pool size. It releases its
//! reservation and its request at once. Each producer that it created or
//! began closes on a blocking thread, and never serves a later lease.

use super::{Call, Owner, Script, Scripts, config, record};
use crate::Topic;
use crate::decision::limits::Budget;
use crate::producer::transaction::Transactions;
use color_eyre::Result;
use color_eyre::eyre::{WrapErr, bail, ensure};
use futures::task::{ArcWake, waker};
use futures::{FutureExt, poll};
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::task::Context;
use std::time::Duration;
use tokio::runtime::Builder;
use tokio::select;
use tokio::sync::{Notify, RwLockWriteGuard};
use tokio::time::timeout;

/// The longest wait for a close. It only stops a hung test.
const HANG: Duration = Duration::from_secs(30);

/// Where a checkout stops.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Point {
    /// It waits for the request of its partition, which a busy lease holds.
    Lock,
    /// It waits for the only producer, which a busy lease holds.
    Wait,
    /// It waits for the creation of a producer.
    Create,
    /// It waits for the begin of a transaction on an idle producer.
    Begin,
}

/// What stops a checkout.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Cause {
    /// The caller drops the request.
    Cancel,
    /// The client loses the partition.
    Revoke,
    /// The step fails. At the wait, the partition is lost before checkout.
    Fail,
}

/// A waker that notifies when the request can make progress.
#[derive(Default)]
struct Woken(Notify);

impl ArcWake for Woken {
    fn wake_by_ref(woken: &Arc<Self>) {
        woken.0.notify_one();
    }
}

/// Every stop point, cause and timing. A cancel or a revoke comes either
/// while the blocking step waits, or after it completed and before the
/// request runs again.
///
/// Falsify: create a producer without a permit, return a slot before its
/// member closes, put a member back after a failed begin, drop a completed
/// creation or begin on the caller's thread, keep the reservation or the
/// request of a stopped checkout, skip the ownership check after checkout,
/// or ignore a revoke while the request waits.
#[test]
fn stopped_checkouts_keep_the_pool_size() -> Result<()> {
    for point in [Point::Lock, Point::Wait, Point::Create, Point::Begin] {
        for cause in [Cause::Cancel, Cause::Revoke, Cause::Fail] {
            for completed in [false, true] {
                let waits = matches!(point, Point::Lock | Point::Wait);
                if (completed && (waits || cause == Cause::Fail))
                    || (point == Point::Lock && cause == Cause::Fail)
                {
                    continue;
                }
                let runtime = Builder::new_current_thread().enable_time().build()?;
                runtime
                    .block_on(stop(point, cause, completed))
                    .wrap_err_with(|| format!("{point:?} {cause:?} completed: {completed}"))?;
            }
        }
    }
    Ok(())
}

/// Stops one checkout, then checks what it released and what closed.
async fn stop(point: Point, cause: Cause, completed: bool) -> Result<()> {
    let script = Arc::new(Script::default());
    let capacity = Budget {
        records: 1,
        bytes: 64 * 1024,
    };
    let transactions = Transactions::new(Scripts(script.clone()), config(1, capacity))?;
    let records = [record(Topic::from("orders"), "k", Some(1))];
    let owner = Owner::default();
    let requester = transactions.requester(owner.clone());
    let started = || transactions.pool.manager().next.load(Ordering::SeqCst);

    let mut busy = None;
    let other = transactions.requester(Owner::default());
    match point {
        Point::Lock => busy = Some(requester.begin(transactions.reserve(&[]).await?).await?),
        Point::Wait => busy = Some(other.begin(transactions.reserve(&[]).await?).await?),
        Point::Create => {}
        Point::Begin => {
            other
                .begin(transactions.reserve(&[]).await?)
                .await?
                .commit()
                .await?;
        }
    }

    let close = script.close.write().await;
    let mut gate = arm(&script, &owner, point, cause).await;

    let mut begin = Box::pin(requester.begin(transactions.reserve(&records).await?));
    let woken = Arc::new(Woken::default());
    let waker = waker(woken.clone());
    let mut context = Context::from_waker(&waker);
    ensure!(
        begin.as_mut().poll(&mut context).is_pending(),
        "the checkout did not stop"
    );
    if completed {
        drop(gate.take());
        woken.0.notified().await;
    }
    // A failed step returns only after its producer closed.
    let mut failing = match cause {
        Cause::Cancel => {
            drop(begin);
            None
        }
        Cause::Revoke => {
            owner.revoked.cancel();
            ensure!(
                matches!(begin.now_or_never(), Some(Err(_))),
                "a revoked request kept waiting"
            );
            None
        }
        Cause::Fail => Some(begin),
    };
    drop(gate);

    // A creation that failed leaves no producer to close. A failed begin
    // returns only after its producer closed.
    let closes = point == Point::Begin || (point == Point::Create && cause != Cause::Fail);
    if closes {
        ensure!(
            closed_first(&script, failing.as_mut()).await?,
            "a failed begin returned before its producer closed"
        );
        ensure!(
            script.worker_closes.load(Ordering::SeqCst) == 0,
            "a producer closed on a runtime thread"
        );
    }
    let before = started();
    let next = transactions.requester(Owner::default());
    let mut lease = Box::pin(next.begin(transactions.reserve(&[]).await?));
    drop(poll!(lease.as_mut()));
    ensure!(
        !closes || started() == before,
        "a creation started while the stopped producer closed"
    );
    drop(close);

    if let Some(busy) = busy.take() {
        busy.commit().await?;
    }
    if let Some(begin) = failing {
        ensure!(begin.await.is_err(), "a failed checkout got a lease");
    }
    let Some(reservation) = transactions.reserve(&records).now_or_never() else {
        bail!("the stopped checkout kept its reservation");
    };
    ensure!(
        requester.request.try_lock().is_ok(),
        "the stopped checkout kept the request"
    );

    let mut lease = lease.await?;
    lease.join(reservation?);
    let lease = lease
        .send(&records, drop)
        .await
        .map_err(|failed| failed.error)?;
    lease.commit().await?;
    served(&script, point)
}

/// Waits until the stopped producer starts to close. Returns `false` when
/// the `failing` begin returns first.
async fn closed_first(
    script: &Script,
    failing: Option<&mut (impl Future + Unpin)>,
) -> Result<bool> {
    let close = async {
        if let Some(begin) = failing {
            select! {
                biased;
                () = script.closing.notified() => true,
                _ = begin => false,
            }
        } else {
            script.closing.notified().await;
            true
        }
    };
    timeout(HANG, close)
        .await
        .wrap_err("the stopped producer never closed")
}

/// Prepares the stop at `point` for `cause`. Returns the gate that holds the
/// blocking step, if the cause needs one.
async fn arm<'a>(
    script: &'a Script,
    owner: &Owner,
    point: Point,
    cause: Cause,
) -> Option<RwLockWriteGuard<'a, ()>> {
    match (point, cause) {
        (Point::Wait, Cause::Fail) => owner.lost.store(true, Ordering::SeqCst),
        (Point::Lock | Point::Wait, _) => {}
        (Point::Create, Cause::Fail) => script.fail_create.store(true, Ordering::SeqCst),
        (Point::Begin, Cause::Fail) => script.fail_begin.store(true, Ordering::SeqCst),
        (Point::Create, _) => return Some(script.init.write().await),
        (Point::Begin, _) => return Some(script.begins.write().await),
    }
    None
}

/// Checks that the next lease ran on a producer that no stopped checkout
/// created or began.
fn served(script: &Script, point: Point) -> Result<()> {
    let served = [Call::Begin, Call::Commit];
    match point {
        Point::Lock | Point::Wait => ensure!(script.calls_of(0) == [served, served].concat()),
        Point::Create => ensure!(script.calls_of(0).is_empty() && script.calls_of(1) == served),
        Point::Begin => ensure!(
            script.calls_of(0) == [Call::Begin, Call::Commit, Call::Begin]
                && script.calls_of(1) == served,
            "a stopped begin served a lease: {:?}",
            script.calls_of(0)
        ),
    }
    Ok(())
}
