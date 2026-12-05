//! Lane time: the union of a session's lane waits, which no budget counts.

use crate::batch::budget;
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
use tokio::time::{Instant, sleep};

/// The budget that each case measures.
const BUDGET: u64 = 300;

/// Lane waits as start and length in milliseconds. Each start is 5 ms off
/// the 10 ms grid that each length and the budget keep, so no wait starts or
/// ends at the instant of a budget deadline.
#[derive(Clone, Debug)]
struct Waits(Vec<(u64, u64)>);

/// The lane time of a session is the union of its waits, also when they
/// overlap. A budget completes when it passed outside every wait.
#[test]
fn prop_lane_time_excluded() {
    fn property(Waits(waits): Waits) -> TestResult {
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
        let (fired, lane) = runtime.block_on(async {
            let start = Instant::now();
            let budget = budget(&context, Duration::from_millis(BUDGET));
            let fired = async {
                budget.await;
                start.elapsed()
            };
            let waits = join_all(waits.iter().map(|&(begin, length)| async move {
                sleep(Duration::from_millis(begin)).await;
                let _wait = gate.wait();
                sleep(Duration::from_millis(length)).await;
            }));
            let (fired, _) = join(fired, waits).await;
            (fired, gate.lane_time())
        });

        let end = waits
            .iter()
            .map(|(begin, length)| begin + length)
            .max()
            .unwrap_or(0);
        let covered = |at: u64| {
            waits
                .iter()
                .any(|&(begin, length)| begin <= at && at < begin + length)
        };
        let union = (0..end).filter(|&at| covered(at)).count();
        let expected = (0..=end + BUDGET)
            .scan(0, |outside, at| {
                *outside += u64::from(!covered(at));
                Some((at + 1, *outside))
            })
            .find(|&(_, outside)| outside == BUDGET)
            .map_or(0, |(at, _)| at);
        if lane != Duration::from_millis(u64::try_from(union).unwrap_or(u64::MAX)) {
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
        Self(waits)
    }

    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        let waits = self.0.clone();
        let count = if waits.len() > 1 { waits.len() } else { 0 };
        Box::new((0..count).map(move |index| {
            let mut fewer = waits.clone();
            fewer.remove(index);
            Self(fewer)
        }))
    }
}
