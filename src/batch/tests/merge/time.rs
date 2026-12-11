//! The phase floor: when the signal of the phases at the end of an attempt
//! fires.

use super::{Context, FAILED, GROUP_CAPACITY, STALL, TIMEOUT};
use crate::batch::tests::paused;
use crate::batch::tests::probe::{Fault, Log, Make, PLAIN, ProbeError};
use crate::batch::{BatchSettings, attempt, batch, register};
use crate::consumer::event_context::EventContext;
use crate::consumer::middleware::tests::test_support::MockEventContext;
use crate::consumer::startup::FlushBudget;
use color_eyre::eyre::{Result, ensure};
use futures::future::join3;
use quickcheck::{Arbitrary, Gen, QuickCheck, TestResult};
use std::time::Duration;
use tokio::select;
use tokio::time::{Instant, sleep};

/// A time after every event of a case. A signal that has not fired by then
/// never fires.
const NEVER: Duration = Duration::from_secs(10);

/// One attempt whose objects wait for the cancel signal. Times are in
/// milliseconds. The work and each `max_wait` keep a 10 ms grid. The cancel and
/// the shutdown are 5 ms off it, so no two events tie.
#[derive(Clone, Debug)]
struct Case {
    /// The time of the handler call.
    work: u64,
    /// The `max_wait` of each of the two definitions.
    max_waits: [u64; 2],
    /// The definitions that the attempt uses: at least one.
    uses: [bool; 2],
    /// Whether each definition `max_waits`, so it forms a merger.
    merger: bool,
    /// Whether the attempt may join a merger.
    join: bool,
    cancel: Option<u64>,
    shutdown: Option<u64>,
}

/// The phase floor is the minimum time before a cancel fires the signal of the
/// phases at the end of an attempt. The signal fires at shutdown or at the
/// cancel, whichever comes first. A cancel counts only after the phase start
/// plus the floor. Without a shutdown and a cancel, the signal never fires.
///
/// The floor is the flush budget. Suppose the attempt can join the mergers of
/// its definitions. Then the floor adds the longest `max_wait` of the used
/// definitions, plus the flush budget of the merger.
#[test]
fn prop_phase_floor() {
    QuickCheck::new().quickcheck((|case| paused(floor(case))) as fn(Case) -> TestResult);
}

/// Checks [`prop_phase_floor`] for one case.
async fn floor(case: Case) -> Result<()> {
    let Case {
        work,
        max_waits,
        uses,
        merger,
        join,
        cancel,
        shutdown,
    } = case;
    let log = Log::default();
    let settings = BatchSettings {
        rows: 1,
        flush_budget: FlushBudget::of(TIMEOUT, STALL)?,
        capacity: GROUP_CAPACITY,
        mock: false,
    };
    let limit = settings.flush_budget.get();
    let definition = |def| batch(Make::new(def, PLAIN, &log));
    let ((first, second), tables, mergers) = if merger {
        let max_wait = |def| definition(def).max_wait(ms(max_waits[def]));
        register((max_wait(0), max_wait(1)), settings)?
    } else {
        register((definition(0), definition(1)), settings)?
    };

    // Each used object waits for the cancel signal in its step, so the
    // attempt ends when the signal fires. The handler's sleep ignores the
    // cancel, so the phases start at `work`.
    let context = Context::new();
    let start = Instant::now();
    let attempt = attempt(
        &tables,
        &(),
        limit,
        join,
        context.clone(),
        |holding| async move {
            let late = Fault {
                late: true,
                ..Fault::default()
            };
            for (handle, used) in [&first, &second].into_iter().zip(uses) {
                if used {
                    holding
                        .batch(handle, |probe| probe.hold(0, late))
                        .map_err(|_| FAILED)?;
                }
            }
            sleep(ms(work)).await;
            Ok::<_, ProbeError>(())
        },
    );
    let measured = async {
        select! {
            result = attempt => Some((result.is_ok(), start.elapsed())),
            () = sleep(NEVER) => None,
        }
    };
    let at_time = |time: Option<u64>, act: fn(&Context)| {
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
    let (measured, ..) = join3(measured, cancelled, stopped).await;
    mergers.close().await;

    let limit = u64::try_from(limit.as_millis())?;
    let waits = (0..2)
        .filter(|&def| uses[def])
        .map(|def| max_waits[def] + limit);
    let floor = limit
        + if join && merger {
            waits.max().unwrap_or(0)
        } else {
            0
        };
    let fired = [
        shutdown.map(|time| time.max(work)),
        cancel.map(|time| time.max(work + floor)),
    ];
    let expected = fired
        .into_iter()
        .flatten()
        .min()
        .map(|time| (true, ms(time)));
    ensure!(
        measured == expected,
        "the attempt ended at {measured:?}, model {expected:?}"
    );
    Ok(())
}

impl Arbitrary for Case {
    fn arbitrary(g: &mut Gen) -> Self {
        let grid = |g: &mut Gen, max: u64| u64::from(u8::arbitrary(g)) % (max / 10 + 1) * 10;
        let time =
            |g: &mut Gen| bool::arbitrary(g).then(|| u64::from(u16::arbitrary(g) % 200) * 10 + 5);
        let first = bool::arbitrary(g);
        Self {
            work: grid(g, 600),
            max_waits: [grid(g, 250), grid(g, 250)],
            uses: [first, !first || bool::arbitrary(g)],
            merger: bool::arbitrary(g),
            join: bool::arbitrary(g),
            cancel: time(g),
            shutdown: time(g),
        }
    }

    /// Drops the cancel, then the shutdown, then the mergers.
    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        let case = self.clone();
        let quieter = [
            case.cancel.is_some().then(|| Self {
                cancel: None,
                ..case.clone()
            }),
            case.shutdown.is_some().then(|| Self {
                shutdown: None,
                ..case.clone()
            }),
            case.join.then(|| Self {
                join: false,
                ..case.clone()
            }),
            case.merger.then(|| Self {
                merger: false,
                ..case.clone()
            }),
        ];
        Box::new(quieter.into_iter().flatten())
    }
}

/// A duration of `value` milliseconds.
fn ms(value: u64) -> Duration {
    Duration::from_millis(value)
}
