//! Unit tests for the `KeyManager` struct in the consumer partition keyed
//! module.
//!
//! This module contains QuickCheck-based property tests to verify the correct
//! functioning of the `KeyManager`, focusing on concurrent execution prevention
//! and complete message processing.

use std::mem::replace;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use crate::consumer::Keyed;
use crate::consumer::partition::ShutdownPhase;
use crate::consumer::partition::keyed::{Arrival, KeyManager, Singles};
use crate::heartbeat::Heartbeat;
use crate::test_util::TEST_RUNTIME;
use ahash::HashMapExt;
use async_stream::stream;
use futures::StreamExt;
use futures::stream::iter;
use futures::stream::pending;
use parking_lot::Mutex;
use quickcheck::{Arbitrary, Gen, TestResult};
use quickcheck_macros::quickcheck;
use scc::{HashMap, HashSet};
use tokio::spawn;
use tokio::sync::watch;
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};
use tokio::time::{sleep, timeout};

/// A sequence of messages with keys and values for testing.
#[derive(Clone, Debug)]
struct Messages(Vec<(u8, u16)>);

/// A wrapper for a vector of u8 values used in `QuickCheck` tests.
#[derive(Clone, Debug)]
struct SimpleMessages(Vec<u8>);

/// A keyed message that holds an in-flight permit.
#[derive(Debug)]
struct Held {
    key: u8,
    _permit: OwnedSemaphorePermit,
}

/// Verifies that `KeyManager` prevents concurrent execution of messages with
/// the same key.
#[quickcheck]
fn prevents_concurrent_key_execution(messages: SimpleMessages) -> TestResult {
    TEST_RUNTIME.block_on(prevents_concurrent_key_execution_impl(messages))
}

/// Verifies that `KeyManager` processes messages for each key in order.
#[quickcheck]
fn processes_messages_in_order(messages: Messages) -> TestResult {
    TEST_RUNTIME.block_on(processes_messages_in_order_impl(messages))
}

/// A message whose key is busy when it arrives waits in the key's queue, and
/// reaches its handler as `Queued`. Every handler waits until the stream gave
/// all its messages, so the first message of each key is `Free` and each
/// later one is `Queued`.
#[quickcheck]
fn marks_queued_arrivals(SimpleMessages(messages): SimpleMessages) -> TestResult {
    TEST_RUNTIME.block_on(async move {
        let total = messages.len();
        let (open_tx, open_rx) = watch::channel(false);
        let (done_tx, done_rx) = watch::channel(0_usize);
        let (_shutdown_tx, shutdown_rx) = watch::channel(ShutdownPhase::default());
        let arrivals = Arc::new(Mutex::new(Vec::with_capacity(total)));
        let end = stream! {
            open_tx.send_replace(true);
            let done = done_rx.clone().wait_for(|done| *done == total).await.map(drop);
            assert!(done.is_ok(), "the done channel closed before every handler ended");
            for message in [0_u8; 0] {
                yield message;
            }
        };
        KeyManager::new(Singles, |key: u8, arrival| {
            let arrivals = arrivals.clone();
            let (mut open, done) = (open_rx.clone(), done_tx.clone());
            async move {
                arrivals.lock().push((key, arrival));
                let opened = open.wait_for(|open| *open).await.map(drop);
                assert!(
                    opened.is_ok(),
                    "the open channel closed before the stream opened it"
                );
                done.send_modify(|done| *done += 1);
            }
        })
        .process_messages(
            iter(messages).chain(end),
            Heartbeat::new("test", Duration::from_secs(30)),
            shutdown_rx,
        )
        .await;

        let mut seen = [false; 256];
        for &(key, arrival) in arrivals.lock().iter() {
            let expected = if replace(&mut seen[usize::from(key)], true) {
                Arrival::Queued
            } else {
                Arrival::Free
            };
            if arrival != expected {
                return TestResult::error(format!("key {key}: {arrival:?}, expected {expected:?}"));
            }
        }
        TestResult::passed()
    })
}

/// Implements the test for preventing concurrent execution of messages with the
/// same key.
async fn prevents_concurrent_key_execution_impl(
    SimpleMessages(messages): SimpleMessages,
) -> TestResult {
    let failed = Arc::new(AtomicBool::new(false));
    let active_keys = Arc::new(HashSet::with_capacity(messages.len()));
    let (_shutdown_tx, shutdown_rx) = watch::channel(ShutdownPhase::default());

    // Define the message processing function
    let process_fn = |key: u8, _| {
        let failed = failed.clone();
        let active_keys = active_keys.clone();

        async move {
            // Attempt to insert the key into the active set
            if active_keys.insert_async(key).await.is_ok() {
                // Simulate processing time
                sleep(Duration::from_micros(key.saturating_mul(100).into())).await;
                active_keys.remove_async(&key).await;
            } else {
                // If insertion fails, it means the key is already being
                // processed
                failed.store(true, Ordering::Release);
            }
        }
    };

    // Process all messages using the KeyManager
    KeyManager::new(Singles, process_fn)
        .process_messages(
            iter(messages),
            Heartbeat::new("test", Duration::from_secs(30)),
            shutdown_rx,
        )
        .await;

    // Check if any concurrent execution was detected
    if failed.load(Ordering::Acquire) {
        TestResult::failed()
    } else {
        TestResult::passed()
    }
}

/// Implements the test for verifying that messages for each key are processed
/// in order.
async fn processes_messages_in_order_impl(Messages(messages): Messages) -> TestResult {
    let processed: Arc<HashMap<u8, Vec<u16>>> = Arc::new(HashMap::new());
    let (_shutdown_tx, shutdown_rx) = watch::channel(ShutdownPhase::default());

    KeyManager::new(Singles, |(key, value), _| {
        let processed = processed.clone();
        async move {
            processed.entry_async(key).await.or_default().push(value);
        }
    })
    .process_messages(
        iter(messages.clone()),
        Heartbeat::new("test", Duration::from_secs(30)),
        shutdown_rx,
    )
    .await;

    let mut expected = ahash::HashMap::with_capacity(messages.len());
    for (key, value) in messages {
        expected.entry(key).or_insert_with(Vec::new).push(value);
    }

    for (key, expected_values) in expected {
        let Some(processed_values) = processed.get_sync(&key) else {
            return TestResult::error(format!(
                "key {key} was never processed (expected {expected_values:?})"
            ));
        };

        let actual = processed_values.get();
        if actual != &expected_values {
            return TestResult::error(format!(
                "key {key} processed values mismatch: expected {expected_values:?}, got {actual:?}"
            ));
        }
    }

    TestResult::passed()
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

    let manager = KeyManager::new(Singles, move |_key: u8, _| {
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

    let manager = KeyManager::new(Singles, move |_key: u8, _| {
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
    let manager = KeyManager::new(Singles, move |held: Held, _| {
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

impl Arbitrary for Messages {
    /// Generates an arbitrary `Messages` instance for `QuickCheck` tests.
    fn arbitrary(g: &mut Gen) -> Self {
        let count = g.size();
        let messages = (0..count)
            .map(|_| (u8::arbitrary(g), u16::arbitrary(g)))
            .collect();
        Self(messages)
    }
}

impl Arbitrary for SimpleMessages {
    /// Generates an arbitrary `SimpleMessages` instance for `QuickCheck` tests.
    fn arbitrary(g: &mut Gen) -> Self {
        let mut messages: Vec<u8> = Vec::arbitrary(g);
        for message in &mut messages {
            *message = *g.choose(&[1, 2, 3, 4]).unwrap_or(&1);
        }
        Self(messages)
    }
}

impl Keyed for (u8, u16) {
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
