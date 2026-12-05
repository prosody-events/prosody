//! Held application timer calls through the leaf, on a memory timer store.
//!
//! A pure model gives the application timers of the key: a schedule adds a
//! time, an unschedule removes it, a clear empties the set, and a replace
//! leaves only its time. A handler call reads its own calls at once, and the
//! store gets them only at a commit or at the end of a successful call.
//! A failed call keeps only what its last commit wrote. Framework timers
//! write at once.

use super::{AttemptError, apply, attempt};
use crate::Key;
use crate::consumer::event_context::{EventContext, PartitionEventContext};
use crate::state::tests::support::UnavailableState;
use crate::timers::TimerType;
use crate::timers::change::tests::Call;
use crate::timers::datetime::CompactDateTime;
use crate::timers::duration::CompactDuration;
use crate::timers::test_support::setup_timer_manager;
use color_eyre::eyre::{Report, Result, bail, ensure, eyre};
use quickcheck::{Arbitrary, Gen, QuickCheck, TestResult};
use serde_json::Value;
use std::collections::BTreeSet;
use tokio::runtime::Builder;
use tokio::sync::watch;

/// The number of distinct times that the steps use.
const TIMES: usize = 4;

/// The error of a scripted handler failure.
const SCRIPTED: &str = "scripted failure";

/// One step of a handler call.
#[derive(Clone, Copy, Debug)]
enum Step {
    /// An application timer call.
    Call(Call),
    /// A read of the application timers.
    Read,
    /// A mid-handler commit.
    Commit,
    /// A framework timer schedule at the time with this index.
    Framework(u8),
}

/// The steps of one handler call, and whether the call fails at its end.
#[derive(Clone, Debug)]
struct Attempt {
    steps: Vec<Step>,
    fails: bool,
}

#[derive(Clone, Debug)]
struct Attempts(Vec<Attempt>);

impl Arbitrary for Step {
    fn arbitrary(g: &mut Gen) -> Self {
        match u8::arbitrary(g) % 8 {
            0 => Self::Read,
            1 => Self::Commit,
            2 => Self::Framework(u8::arbitrary(g) % TIMES as u8),
            _ => Self::Call(Call::arbitrary(g)),
        }
    }
}

impl Arbitrary for Attempt {
    fn arbitrary(g: &mut Gen) -> Self {
        let steps = usize::arbitrary(g) % 8;
        Self {
            steps: (0..steps).map(|_| Step::arbitrary(g)).collect(),
            fails: u8::arbitrary(g) % 4 == 0,
        }
    }

    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        let fails = self.fails;
        Box::new(self.steps.shrink().map(move |steps| Self { steps, fails }))
    }
}

impl Arbitrary for Attempts {
    fn arbitrary(g: &mut Gen) -> Self {
        let attempts = 1 + usize::arbitrary(g) % 4;
        Self((0..attempts).map(|_| Attempt::arbitrary(g)).collect())
    }

    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        Box::new(self.0.shrink().map(Self))
    }
}

/// The leaf holds each application timer call until a commit or the end of
/// a successful call, a read sees the held calls, and framework timers write
/// at once.
#[test]
fn prop_held_timer_calls_follow_the_model() {
    fn prop(attempts: Attempts) -> TestResult {
        let result = Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(Report::from)
            .and_then(|runtime| runtime.block_on(run(attempts)));
        match result {
            Ok(()) => TestResult::passed(),
            Err(error) => TestResult::error(format!("{error:?}")),
        }
    }

    QuickCheck::new().quickcheck(prop as fn(Attempts) -> TestResult);
}

/// Runs each attempt through the leaf over one key, and checks the store
/// against the model after each one.
async fn run(attempts: Attempts) -> Result<()> {
    let (_stream, manager, shutdown) = setup_timer_manager().await?;
    let base = CompactDateTime::now()?.add_duration(CompactDuration::new(3600))?;
    let mut instants = [base; TIMES];
    for (index, instant) in instants.iter_mut().enumerate() {
        *instant = base.add_duration(CompactDuration::new(60 * index as u32))?;
    }
    let key = Key::from("held");
    let mut stored = BTreeSet::new();

    for Attempt { steps, fails } in attempts.0 {
        let context = PartitionEventContext::new(
            key.clone(),
            shutdown.subscribe(),
            watch::channel(false),
            manager.clone(),
            UnavailableState::<Value>::new(),
        );
        let (manager, key, instants) = (&manager, &key, &instants);
        let mut written = stored.clone();
        let committed = &mut written;
        let mut held = stored.clone();
        let result = attempt(&(), context, |context| async move {
            for step in steps {
                match step {
                    Step::Call(call) => change(&mut held, call),
                    Step::Read => {
                        let read = context.scheduled(TimerType::Application).await?;
                        ensure!(
                            read == times(&held, instants),
                            "read {read:?}, held {held:?}"
                        );
                    }
                    Step::Commit => {
                        apply(&context).await?;
                        committed.clone_from(&held);
                    }
                    Step::Framework(index) => {
                        let time = instants[usize::from(index)];
                        context.schedule(time, TimerType::DeferredMessage).await?;
                        let framework = manager
                            .scheduled_times(key, TimerType::DeferredMessage)
                            .await?;
                        ensure!(framework.contains(&time), "a framework timer was held");
                    }
                }
                if let Step::Call(call) = step {
                    issue(&context, instants, call).await?;
                }
            }
            if fails {
                bail!(SCRIPTED);
            }
            Ok(held)
        })
        .await;

        stored = match result {
            Ok(flushed) => flushed.into_parts().0,
            Err(AttemptError::Handler(error)) if error.to_string() == SCRIPTED => written,
            Err(AttemptError::Handler(error)) => return Err(error),
            Err(AttemptError::Phase { failure, .. }) => bail!("a phase failed: {failure}"),
        };
        let mut rows = manager.scheduled_times(key, TimerType::Application).await?;
        rows.sort_unstable();
        let expected = times(&stored, instants);
        ensure!(rows == expected, "stored {rows:?}, model {expected:?}");
    }
    Ok(())
}

/// Makes `call` through `context`.
async fn issue<C: EventContext>(
    context: &C,
    instants: &[CompactDateTime; TIMES],
    call: Call,
) -> Result<()> {
    let instant = |index: u8| instants[usize::from(index)];
    let application = TimerType::Application;
    let result = match call {
        Call::Schedule(index) => context.schedule(instant(index), application).await,
        Call::Unschedule(index) => context.unschedule(instant(index), application).await,
        Call::Clear => context.clear_scheduled(application).await,
        Call::Replace(index) => {
            context
                .clear_and_schedule(instant(index), application)
                .await
        }
    };
    result.map_err(|error| eyre!("{error}"))
}

/// Applies `call` to the model set of time indexes.
fn change(set: &mut BTreeSet<u8>, call: Call) {
    match call {
        Call::Schedule(index) => {
            set.insert(index);
        }
        Call::Unschedule(index) => {
            set.remove(&index);
        }
        Call::Clear => set.clear(),
        Call::Replace(index) => {
            set.clear();
            set.insert(index);
        }
    }
}

/// The sorted times of the model set.
fn times(set: &BTreeSet<u8>, instants: &[CompactDateTime; TIMES]) -> Vec<CompactDateTime> {
    set.iter()
        .map(|index| instants[usize::from(*index)])
        .collect()
}
