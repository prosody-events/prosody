//! Lane time: the union of a session's lane waits, which no budget and no
//! phase floor counts.

use crate::batch::signal::Clock;
use crate::batch::tests::paused;
use crate::batch::{budget, lane_time};
use crate::consumer::event_context::EventContext;
use crate::consumer::middleware::tests::test_support::MockEventContext;
use crate::state::descriptor::Registered;
use crate::state::session::LifecycleAccess;
use crate::state::session::sealed::StateLifecycle;
use color_eyre::eyre::{Result, ensure};
use futures::future::{join, join_all, join4};
use quickcheck::{Arbitrary, Gen, QuickCheck, TestResult};
use serde_json::Value;
use std::pin::pin;
use std::time::Duration;
use tokio::select;
use tokio::time::{Instant, sleep};

/// A time after every event of a case. A signal that has not fired by then
/// never fires.
const NEVER: Duration = Duration::from_secs(10);

/// Lane waits as start and length in milliseconds, and the start `at` of a
/// budget and a phase signal whose floor is `floor`. The attempt's cancel
/// and the shutdown come at any millisecond. Each start is 5 ms off the
/// 10 ms grid that each length and the floor keep. So some waits start
/// before the budget, or contain its start.
#[derive(Clone, Debug)]
struct Case {
    at: u64,
    floor: u64,
    cancel: Option<u64>,
    shutdown: Option<u64>,
    waits: Vec<(u64, u64)>,
}

/// The lane time of a session is the union of its waits, also when they
/// overlap, and a lane time measure counts only the waits since its start.
/// A budget completes when it passed outside every wait since its start. The
/// phase signal fires at shutdown, or at the later of the attempt's cancel
/// and the end of a budget of the floor, whichever comes first. Without
/// either, it never fires.
///
/// This property stays apart from `prop_lane_isolation`. Its oracle needs the
/// exact start and length of each wait, and in a lane the group decides when
/// a wait ends.
#[test]
fn prop_lane_time_excluded() {
    QuickCheck::new().quickcheck((|case| paused(excluded(case))) as fn(Case) -> TestResult);
}

/// Checks [`prop_lane_time_excluded`] for one case.
async fn excluded(case: Case) -> Result<()> {
    let Case {
        at,
        floor,
        cancel,
        shutdown,
        ref waits,
    } = case;
    let context = MockEventContext::<Value>::new();
    let session = context.state(Registered::new(LifecycleAccess))?;
    let holds = session.holds();
    let gate = holds.gate();
    let clock = Clock::default();
    let signal = clock.signal();
    let start = Instant::now();
    let measured = async {
        sleep(ms(at)).await;
        let lane = lane_time(&context);
        let budgeted = async {
            budget(&context, ms(floor)).await;
            start.elapsed()
        };
        let fired = pin!(async {
            select! {
                () = signal.on_cancel() => Some(start.elapsed()),
                () = sleep(NEVER) => None,
            }
        });
        let (ended, fired) = join(budgeted, clock.watch(&context, ms(floor), fired)).await;
        (ended, fired, lane)
    };
    let waiting = join_all(waits.iter().map(|&(begin, length)| async move {
        sleep(ms(begin)).await;
        let _wait = gate.wait();
        sleep(ms(length)).await;
    }));
    let at_time = |time: Option<u64>, act: fn(&MockEventContext<Value>)| {
        let context = &context;
        async move {
            if let Some(time) = time {
                sleep(ms(time)).await;
                act(context);
            }
        }
    };
    let cancelled = at_time(cancel, MockEventContext::cancel);
    let stopped = at_time(shutdown, MockEventContext::request_shutdown);
    let ((ended, fired, lane), ..) = join4(measured, waiting, cancelled, stopped).await;
    let lane = lane();

    let last = waits
        .iter()
        .map(|(begin, length)| begin + length)
        .max()
        .unwrap_or(0);
    let covered = |time: u64| {
        waits
            .iter()
            .any(|&(begin, length)| begin <= time && time < begin + length)
    };
    let union: u64 = (at..last).map(|time| u64::from(covered(time))).sum();
    let outside = (at..).filter(|&time| !covered(time));
    let end = outside
        .take(usize::try_from(floor)?)
        .last()
        .map_or(at, |time| time + 1);
    let expected = [
        shutdown.map(|time| time.max(at)),
        cancel.map(|time| time.max(end)),
    ];
    let expected = expected.into_iter().flatten().min().map(ms);
    ensure!(lane == ms(union), "lane time {lane:?}, union {union} ms");
    ensure!(
        ended == ms(end),
        "budget ended at {ended:?}, model {end} ms"
    );
    ensure!(fired == expected, "fired at {fired:?}, model {expected:?}");
    Ok(())
}

impl Arbitrary for Case {
    fn arbitrary(g: &mut Gen) -> Self {
        let count = 1 + usize::from(u8::arbitrary(g) % 5);
        let waits = (0..count)
            .map(|_| {
                let begin = u64::from(u8::arbitrary(g) % 60) * 10 + 5;
                let length = u64::from(u8::arbitrary(g) % 40) * 10;
                (begin, length)
            })
            .collect();
        let time = |g: &mut Gen| bool::arbitrary(g).then(|| u64::from(u16::arbitrary(g) % 2000));
        Self {
            at: u64::from(u8::arbitrary(g) % 30) * 10 + 5,
            floor: u64::from(u8::arbitrary(g) % 100) * 10,
            cancel: time(g),
            shutdown: time(g),
            waits,
        }
    }

    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        let case = self.clone();
        let count = if case.waits.len() > 1 {
            case.waits.len()
        } else {
            0
        };
        Box::new((0..count).map(move |index| {
            let mut waits = case.waits.clone();
            waits.remove(index);
            Self {
                waits,
                ..case.clone()
            }
        }))
    }
}

/// A duration of `value` milliseconds.
fn ms(value: u64) -> Duration {
    Duration::from_millis(value)
}
