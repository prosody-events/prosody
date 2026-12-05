//! The cancel signal of the phases, and the row pool of a subscription.

use crate::batch::signal::Clock;
use crate::batch::table::{Row, Subscription};
use crate::consumer::event_context::EventContext;
use crate::consumer::middleware::tests::test_support::MockEventContext;
use futures::FutureExt;
use quickcheck::{Arbitrary, Gen, QuickCheck, TestResult};
use std::collections::BTreeSet;
use std::pin::pin;
use std::time::Duration;
use tokio::runtime::Builder;
use tokio::time::{Instant, sleep};

/// When the attempt's cancel and the shutdown come, and the phase floor, in
/// milliseconds.
#[derive(Clone, Copy, Debug)]
struct Timing {
    floor: u16,
    cancel: Option<u16>,
    shutdown: Option<u16>,
}

/// A sequence of claims and releases on a pool of `rows` rows.
#[derive(Clone, Debug)]
struct Pool {
    rows: u8,
    releases: Vec<Option<u8>>,
}

impl Arbitrary for Timing {
    fn arbitrary(g: &mut Gen) -> Self {
        Self {
            floor: u16::arbitrary(g) % 1000,
            cancel: bool::arbitrary(g).then(|| u16::arbitrary(g) % 2000),
            shutdown: bool::arbitrary(g).then(|| u16::arbitrary(g) % 2000),
        }
    }
}

impl Arbitrary for Pool {
    fn arbitrary(g: &mut Gen) -> Self {
        Self {
            rows: u8::arbitrary(g) % 4 + 1,
            releases: Vec::arbitrary(g),
        }
    }

    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        let rows = self.rows;
        Box::new(
            self.releases
                .shrink()
                .map(move |releases| Self { rows, releases }),
        )
    }
}

/// The signal fires at shutdown, or at the later of the attempt's cancel and
/// the floor, whichever comes first. Without either, it never fires.
#[test]
fn prop_signal_floor() {
    fn property(timing: Timing) -> TestResult {
        let runtime = match Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
        {
            Ok(runtime) => runtime,
            Err(error) => return TestResult::error(error.to_string()),
        };
        let fired = runtime.block_on(async {
            let context = MockEventContext::<()>::new();
            let clock = Clock::default();
            let signal = clock.signal();
            let start = Instant::now();
            let cancel = timing.cancel.map(|at| {
                let context = context.clone();
                tokio::spawn(async move {
                    sleep(ms(at)).await;
                    context.cancel();
                })
            });
            let shutdown = timing.shutdown.map(|at| {
                let context = context.clone();
                tokio::spawn(async move {
                    sleep(ms(at)).await;
                    context.request_shutdown();
                })
            });
            let work = async {
                tokio::select! {
                    () = signal.on_cancel() => Some(start.elapsed()),
                    () = sleep(Duration::from_secs(10)) => None,
                }
            };
            let fired = clock.watch(&context, ms(timing.floor), pin!(work)).await;
            cancel
                .into_iter()
                .chain(shutdown)
                .for_each(|task| task.abort());
            fired
        });

        let floor = timing.cancel.map(|at| ms(at).max(ms(timing.floor)));
        let expected = match (floor, timing.shutdown.map(ms)) {
            (Some(floor), Some(shutdown)) => Some(floor.min(shutdown)),
            (floor, shutdown) => floor.or(shutdown),
        };
        if fired == expected {
            TestResult::passed()
        } else {
            TestResult::error(format!("fired at {fired:?}, model {expected:?}"))
        }
    }
    QuickCheck::new().quickcheck(property as fn(Timing) -> TestResult);
}

/// A claim gives a row that no live claim holds, and waits only when every
/// row is held. A release frees the row for the next claim, and wakes a claim
/// that waits.
#[test]
fn prop_row_pool() {
    fn property(pool: Pool) -> TestResult {
        let rows = usize::from(pool.rows);
        let subscription = Subscription::new(rows, 0);
        let mut held: Vec<Row> = Vec::new();
        let mut waiting = None;
        for release in pool.releases {
            match release.filter(|_| !held.is_empty()) {
                None => {
                    let mut claim = Box::pin(subscription.claim());
                    match claim.as_mut().now_or_never() {
                        Some(row) if held.len() < rows => held.push(row),
                        Some(_) => return TestResult::error("a claim beyond the pool succeeded"),
                        None if held.len() < rows => {
                            return TestResult::error("a claim waited while a row was free");
                        }
                        None => {
                            waiting.get_or_insert(claim);
                        }
                    }
                }
                Some(index) => {
                    held.swap_remove(usize::from(index) % held.len());
                    if let Some(mut claim) = waiting.take() {
                        let Some(row) = claim.as_mut().now_or_never() else {
                            return TestResult::error("a release did not wake the waiting claim");
                        };
                        held.push(row);
                    }
                }
            }
            let indices: BTreeSet<usize> = held.iter().map(|row| row.index).collect();
            if indices.len() != held.len() {
                return TestResult::error(format!("two claims hold one row: {indices:?}"));
            }
        }
        TestResult::passed()
    }
    QuickCheck::new().quickcheck(property as fn(Pool) -> TestResult);
}

/// A duration of `value` milliseconds.
fn ms(value: u16) -> Duration {
    Duration::from_millis(value.into())
}
