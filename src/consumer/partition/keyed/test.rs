//! Tests of the `KeyManager` in the consumer partition keyed module.

use std::future::ready;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use async_stream::stream;
use color_eyre::eyre::{Result, WrapErr, ensure};
use futures::stream::{iter, once, pending};
use futures::{Stream, StreamExt};
use parking_lot::Mutex;
use quickcheck_macros::quickcheck;
use tokio::runtime::Builder;
use tokio::spawn;
use tokio::sync::watch;
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};
use tokio::task::yield_now;
use tokio::time::{sleep, timeout};

use crate::consumer::Keyed;
use crate::consumer::partition::ShutdownPhase;
use crate::consumer::partition::keyed::{KeyManager, Singles};
use crate::heartbeat::Heartbeat;

/// The count of keys in a stream. A key often repeats, so a key often has a
/// backlog.
const KEYS: u8 = 4;

/// A step of a handler: it started or ended the message at an index.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Step {
    Start(usize),
    End(usize),
}

/// A keyed message that holds an in-flight permit.
#[derive(Debug)]
struct Held {
    key: u8,
    _permit: OwnedSemaphorePermit,
}

/// Under `Singles`, a key manager runs every message once. It runs one
/// message of a key at a time, in the arrival order of the key.
///
/// Every handler waits until the stream gave all its messages. So every later
/// message of a key waits in its queue, and starts only at a completion.
#[quickcheck]
fn runs_each_key_in_order(keys: Vec<u8>) -> Result<()> {
    let keys = keys.into_iter().map(|key| key % KEYS).collect();
    Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()?
        .block_on(run_each_key_in_order(keys))
}

async fn run_each_key_in_order(keys: Vec<u8>) -> Result<()> {
    let total = keys.len();
    let (open_rx, done_tx, end) = held(total);
    let (_shutdown_tx, shutdown_rx) = watch::channel(ShutdownPhase::default());
    let trace = Arc::new(Mutex::new(Vec::with_capacity(2 * total)));

    let manager = KeyManager::new(Singles, |(_, index): (u8, usize)| {
        let (trace, mut open, done) = (trace.clone(), open_rx.clone(), done_tx.clone());
        async move {
            trace.lock().push(Step::Start(index));
            open.wait_for(|open| *open).await?;
            // Two handlers of one key that run together interleave here.
            yield_now().await;
            trace.lock().push(Step::End(index));
            done.send_modify(|done| *done += 1);
            Ok::<_, watch::error::RecvError>(())
        }
    });
    let processed = manager.process_messages(
        iter(keys.iter().copied().zip(0..)).chain(end),
        Heartbeat::new("test", Duration::from_secs(30)),
        shutdown_rx,
    );
    timeout(Duration::from_secs(60), processed)
        .await
        .wrap_err_with(|| format!("a message never ended: {:?}", trace.lock()))?;

    let trace = trace.lock();
    for key in 0..KEYS {
        let actual = trace.iter().filter(|step| {
            let (Step::Start(index) | Step::End(index)) = **step;
            keys[index] == key
        });
        let expected = (0..total)
            .filter(|index| keys[*index] == key)
            .flat_map(|index| [Step::Start(index), Step::End(index)]);
        ensure!(
            actual.copied().eq(expected),
            "key {key}: steps {trace:?} are not one message at a time in arrival order"
        );
    }
    Ok(())
}

/// Holds each handler until the stream gave all its messages, so each later
/// message of a key waits in its queue. Returns the open signal, the count of
/// ended messages, and the stream end, which waits until `total` ended. The
/// manager stops at the end of its stream, so a message that never ends
/// leaves the count short until the hang guard fails the test.
pub(super) fn held<T>(
    total: usize,
) -> (
    watch::Receiver<bool>,
    watch::Sender<usize>,
    impl Stream<Item = T>,
) {
    let (open_tx, open_rx) = watch::channel(false);
    let (done_tx, mut done_rx) = watch::channel(0_usize);
    let end = once(async move {
        open_tx.send_replace(true);
        done_rx.wait_for(|done| *done == total).await.map(drop)
    })
    .filter_map(|_| ready(None));
    (open_rx, done_tx, end)
}

/// Verifies that in-flight handlers are allowed to complete during the grace
/// period between `Draining` and `Terminating`.
#[tokio::test]
async fn grace_period_allows_inflight_to_complete() {
    let started = Arc::new(Notify::new());
    let completed = Arc::new(AtomicBool::new(false));
    let (shutdown_tx, shutdown_rx) = watch::channel(ShutdownPhase::default());

    let started_clone = started.clone();
    let completed_clone = completed.clone();

    let manager = KeyManager::new(Singles, move |_key: u8| {
        let started = started_clone.clone();
        let completed = completed_clone.clone();
        async move {
            started.notify_one();
            sleep(Duration::from_millis(50)).await;
            completed.store(true, Ordering::Release);
        }
    });

    // Stream yields one message then stays pending (simulates a live stream)
    let messages = iter([1u8]).chain(pending::<u8>());

    let started_wait = started.clone();
    spawn(async move {
        started_wait.notified().await;
        let _ = shutdown_tx.send(ShutdownPhase::Draining);
        sleep(Duration::from_millis(200)).await;
        let _ = shutdown_tx.send(ShutdownPhase::Terminating);
    });

    manager
        .process_messages(
            messages,
            Heartbeat::new("test", Duration::from_secs(30)),
            shutdown_rx,
        )
        .await;

    assert!(
        completed.load(Ordering::Acquire),
        "in-flight handler should complete during grace period"
    );
}

/// Verifies that queued messages for a busy key are not started after draining
/// begins.
#[tokio::test]
async fn drain_prevents_queued_work_from_starting() {
    let started = Arc::new(Notify::new());
    let count = Arc::new(AtomicUsize::new(0));
    let (shutdown_tx, shutdown_rx) = watch::channel(ShutdownPhase::default());

    let started_clone = started.clone();
    let count_clone = count.clone();

    let manager = KeyManager::new(Singles, move |_key: u8| {
        let started = started_clone.clone();
        let count = count_clone.clone();
        async move {
            count.fetch_add(1, Ordering::AcqRel);
            started.notify_one();
            sleep(Duration::from_millis(100)).await;
        }
    });

    // Two messages with the same key — second will be queued while first runs
    let messages = iter([1u8, 1u8]).chain(pending::<u8>());

    let started_wait = started.clone();
    spawn(async move {
        started_wait.notified().await;
        let _ = shutdown_tx.send(ShutdownPhase::Draining);
        sleep(Duration::from_millis(200)).await;
        let _ = shutdown_tx.send(ShutdownPhase::Terminating);
    });

    manager
        .process_messages(
            messages,
            Heartbeat::new("test", Duration::from_secs(30)),
            shutdown_rx,
        )
        .await;

    assert_eq!(
        count.load(Ordering::Acquire),
        1,
        "queued message should not start after draining begins"
    );
}

/// A drain releases the permits that the input stream and the queued
/// messages hold, while a task is still in flight. Another waiter then gets a
/// freed permit before the drain ends.
///
/// Falsify: keep the input stream alive, or keep the queued messages. The
/// stream then takes the freed permit, or no permit is freed.
#[tokio::test]
async fn drain_releases_unstarted_permits() {
    let permits = Arc::new(Semaphore::new(2));
    let waiting = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let (shutdown_tx, shutdown_rx) = watch::channel(ShutdownPhase::default());

    // Every message has key 1. The first runs, the second is queued, and the
    // stream then waits for a permit for the third.
    let (source, arrived) = (Arc::clone(&permits), Arc::clone(&waiting));
    let messages = stream! {
        for index in 0_u8.. {
            if index == 2 {
                arrived.notify_one();
            }
            let Ok(permit) = Arc::clone(&source).acquire_owned().await else {
                break;
            };
            yield Held { key: 1, _permit: permit };
        }
    };

    let finish = Arc::clone(&release);
    let manager = KeyManager::new(Singles, move |held: Held| {
        let release = Arc::clone(&finish);
        async move {
            release.notified().await;
            drop(held);
        }
    });
    let processed = spawn(manager.process_messages(
        messages,
        Heartbeat::new("test", Duration::from_secs(30)),
        shutdown_rx,
    ));

    waiting.notified().await;
    assert!(shutdown_tx.send(ShutdownPhase::Draining).is_ok());
    let freed = timeout(Duration::from_secs(5), permits.acquire()).await;
    assert!(freed.is_ok(), "the drain kept every unstarted permit");

    release.notify_one();
    assert!(processed.await.is_ok());
}

impl Keyed for (u8, usize) {
    type Key = u8;

    fn key(&self) -> &Self::Key {
        &self.0
    }
}

impl Keyed for Held {
    type Key = u8;

    fn key(&self) -> &Self::Key {
        &self.key
    }
}

impl Keyed for u8 {
    type Key = u8;

    fn key(&self) -> &Self::Key {
        self
    }
}
