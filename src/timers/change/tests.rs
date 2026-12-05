//! A held timer change against the same calls written at once.
//!
//! Each case runs the same calls on two keys of one manager. One key writes
//! each call at once. The other holds the calls of an attempt in a
//! [`TimerChange`] and applies it at the end of the attempt. After each
//! attempt, the read through the change and the timers after the apply must
//! equal the timers of the first key. A repeat of the apply must change
//! nothing.

use super::{APPLICATION, TimerChange, apply, request};
use crate::Key;
use crate::timers::TimerManager;
use crate::timers::datetime::CompactDateTime;
use crate::timers::duration::CompactDuration;
use crate::timers::store::TriggerStore;
use crate::timers::test_support::setup_timer_manager;
use color_eyre::eyre::{Result, ensure};
use opentelemetry::Context;
use quickcheck::{Arbitrary, Gen, QuickCheck, TestResult};
use tokio::runtime::Builder;
use tracing::Span;
use uuid::Uuid;

/// The number of distinct times that the calls use.
const TIMES: usize = 4;

/// One application timer call of a handler. The index names the time.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Call {
    Schedule(u8),
    Unschedule(u8),
    Clear,
    Replace(u8),
}

/// The timer calls of each attempt, in order.
#[derive(Clone, Debug)]
pub(crate) struct Attempts(Vec<Vec<Call>>);

impl Arbitrary for Call {
    fn arbitrary(g: &mut Gen) -> Self {
        let time = u8::arbitrary(g) % TIMES as u8;
        match u8::arbitrary(g) % 7 {
            0 | 1 => Self::Schedule(time),
            2 | 3 => Self::Unschedule(time),
            4 => Self::Clear,
            _ => Self::Replace(time),
        }
    }
}

impl Arbitrary for Attempts {
    fn arbitrary(g: &mut Gen) -> Self {
        let attempts = 1 + usize::arbitrary(g) % 4;
        Self(
            (0..attempts)
                .map(|_| {
                    let calls = usize::arbitrary(g) % 7;
                    (0..calls).map(|_| Call::arbitrary(g)).collect()
                })
                .collect(),
        )
    }

    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        Box::new(self.0.shrink().map(Self))
    }
}

/// Runs `attempts` on two fresh keys of `timers`, and checks that the held
/// key reads and ends as the key that writes at once.
///
/// # Errors
///
/// Returns an error when a timer operation fails or the keys differ.
pub(crate) async fn held_matches_immediate<T: TriggerStore>(
    manager: &TimerManager<T>,
    attempts: Attempts,
) -> Result<()> {
    let base = CompactDateTime::now()?.add_duration(CompactDuration::new(3600))?;
    let mut instants = [base; TIMES];
    for (index, instant) in instants.iter_mut().enumerate() {
        *instant = base.add_duration(CompactDuration::new(60 * index as u32))?;
    }
    let id = Uuid::new_v4();
    let immediate = Key::from(format!("immediate-{id}"));
    let held = Key::from(format!("held-{id}"));

    for calls in attempts.0 {
        let mut change = TimerChange::default();
        for call in calls {
            write(manager, &immediate, &instants, call).await?;
            hold(&mut change, &instants, call);
        }
        let expected = scheduled(manager, &immediate).await?;

        let mut read = manager.scheduled_times(&held, APPLICATION).await?;
        change.read(&mut read);
        ensure!(
            read == expected,
            "the held read {read:?} is not {expected:?}"
        );

        for repeat in 0..2_u8 {
            apply(manager, &held, &change).await?;
            let applied = scheduled(manager, &held).await?;
            ensure!(
                applied == expected,
                "apply {repeat} gave {applied:?}, not {expected:?}"
            );
        }
    }
    Ok(())
}

/// Writes `call` at once.
async fn write<T: TriggerStore>(
    manager: &TimerManager<T>,
    key: &Key,
    instants: &[CompactDateTime; TIMES],
    call: Call,
) -> Result<()> {
    let instant = |index: u8| instants[usize::from(index)];
    let now = |index: u8| request(key, instant(index), Span::none(), &Context::new());
    match call {
        Call::Schedule(index) => manager.schedule(now(index)).await?,
        Call::Unschedule(index) => manager.unschedule(key, instant(index), APPLICATION).await?,
        Call::Clear => manager.unschedule_all(key, APPLICATION).await?,
        Call::Replace(index) => manager.clear_and_schedule(now(index)).await?,
    }
    Ok(())
}

/// Holds `call` in `change`.
fn hold(change: &mut TimerChange, instants: &[CompactDateTime; TIMES], call: Call) {
    let time = |index: u8| instants[usize::from(index)];
    match call {
        Call::Schedule(index) => change.schedule(time(index), Context::new()),
        Call::Unschedule(index) => change.unschedule(time(index)),
        Call::Clear => change.clear(),
        Call::Replace(index) => change.replace(time(index), Context::new()),
    }
}

/// The sorted application timers of `key`.
async fn scheduled<T: TriggerStore>(
    manager: &TimerManager<T>,
    key: &Key,
) -> Result<Vec<CompactDateTime>> {
    let mut sorted = manager.scheduled_times(key, APPLICATION).await?;
    sorted.sort_unstable();
    Ok(sorted)
}

/// The held change of each attempt equals the calls written at once, on the
/// memory store.
#[test]
fn prop_held_timers_match_immediate_calls() {
    fn prop(attempts: Attempts) -> TestResult {
        let run = async {
            let (_stream, manager, _shutdown) = setup_timer_manager().await?;
            held_matches_immediate(&manager, attempts).await
        };
        let result = Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(Into::into)
            .and_then(|runtime| runtime.block_on(run));
        match result {
            Ok(()) => TestResult::passed(),
            Err(error) => TestResult::error(format!("{error:?}")),
        }
    }

    QuickCheck::new().quickcheck(prop as fn(Attempts) -> TestResult);
}
