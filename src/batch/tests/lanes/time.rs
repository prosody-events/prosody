//! Lane time: the union of a session's lane waits, which no budget counts.

use super::GUARD;
use crate::batch::{budget, lane_time};
use crate::consumer::event_context::EventContext;
use crate::consumer::middleware::tests::test_support::MockEventContext;
use crate::state::descriptor::Registered;
use crate::state::session::LifecycleAccess;
use crate::state::session::sealed::StateLifecycle;
use futures::future::{join, join_all};
use quickcheck::{Arbitrary, Gen, QuickCheck, TestResult};
use serde_json::Value;
use std::time::Duration;
use tokio::runtime::Builder;
use tokio::time::{Instant, sleep, timeout};

/// The budget that each case measures.
const BUDGET: u64 = 300;

/// Lane waits as start and length in milliseconds, and the start `at` of the
/// budget. Each start is 5 ms off the 10 ms grid that each length and the
/// budget keep. So some waits start before the budget, or contain its start.
#[derive(Clone, Debug)]
struct Waits {
    at: u64,
    waits: Vec<(u64, u64)>,
}

/// The lane time of a session is the union of its waits, also when they
/// overlap. A budget completes when it passed outside every wait since its
/// start, and a lane time measure counts only the waits since its start.
#[test]
fn prop_lane_time_excluded() {
    fn property(Waits { at, waits }: Waits) -> TestResult {
        let runtime = match Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
        {
            Ok(runtime) => runtime,
            Err(error) => return TestResult::error(error.to_string()),
        };
        let context = MockEventContext::<Value>::new();
        let Ok(session) = context.state(Registered::new(LifecycleAccess)) else {
            return TestResult::error("the mock context has no session");
        };
        let holds = session.holds();
        let gate = holds.gate();
        let guarded = runtime.block_on(async {
            timeout(GUARD, async {
                let start = Instant::now();
                let measured = async {
                    sleep(Duration::from_millis(at)).await;
                    let lane = lane_time(&context);
                    budget(&context, Duration::from_millis(BUDGET)).await;
                    (start.elapsed(), lane)
                };
                let waits = join_all(waits.iter().map(|&(begin, length)| async move {
                    sleep(Duration::from_millis(begin)).await;
                    let _wait = gate.wait();
                    sleep(Duration::from_millis(length)).await;
                }));
                let ((fired, lane), _) = join(measured, waits).await;
                (fired, lane())
            })
            .await
        });
        let Ok((fired, lane)) = guarded else {
            return TestResult::error("the budget never fired");
        };

        let end = waits
            .iter()
            .map(|(begin, length)| begin + length)
            .max()
            .unwrap_or(0);
        let covered = |time: u64| {
            waits
                .iter()
                .any(|&(begin, length)| begin <= time && time < begin + length)
        };
        let union: u64 = (at..end).map(|time| u64::from(covered(time))).sum();
        let expected = (at..=at.max(end) + BUDGET)
            .scan(0, |outside, time| {
                *outside += u64::from(!covered(time));
                Some((time + 1, *outside))
            })
            .find(|&(_, outside)| outside == BUDGET)
            .map_or(0, |(time, _)| time);
        if lane != Duration::from_millis(union) {
            return TestResult::error(format!("lane time {lane:?}, union {union} ms"));
        }
        if fired != Duration::from_millis(expected) {
            return TestResult::error(format!("budget fired at {fired:?}, expected {expected} ms"));
        }
        TestResult::passed()
    }
    QuickCheck::new().quickcheck(property as fn(Waits) -> TestResult);
}

impl Arbitrary for Waits {
    fn arbitrary(g: &mut Gen) -> Self {
        let count = 1 + usize::from(u8::arbitrary(g) % 5);
        let waits = (0..count)
            .map(|_| {
                let begin = u64::from(u8::arbitrary(g) % 60) * 10 + 5;
                let length = u64::from(u8::arbitrary(g) % 40) * 10;
                (begin, length)
            })
            .collect();
        Self {
            at: u64::from(u8::arbitrary(g) % 30) * 10 + 5,
            waits,
        }
    }

    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        let Self { at, waits } = self.clone();
        let count = if waits.len() > 1 { waits.len() } else { 0 };
        Box::new((0..count).map(move |index| {
            let mut fewer = waits.clone();
            fewer.remove(index);
            Self { at, waits: fewer }
        }))
    }
}
