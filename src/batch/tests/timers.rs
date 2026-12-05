//! Held application timer calls through the leaf, on a memory timer store.
//!
//! A pure model gives the application timers of the key: a schedule adds a
//! time, an unschedule removes it, a clear empties the set, and a replace
//! leaves only its time. A handler call reads its own calls at once, and the
//! store gets them only at a commit or at the end of a successful call.
//! A failed call keeps only what its last commit wrote. Framework timers,
//! calls on a cancelled context, and calls through a context after its
//! attempt write at once. A commit whose timer flush fails leaves the change
//! to the end of the call.

use super::{AttemptError, apply, attempt};
use crate::Key;
use crate::consumer::event_context::{EventContext, PartitionEventContext};
use crate::consumer::middleware::tests::test_support::MockEventContext;
use crate::error::ErrorCategory;
use crate::state::tests::support::UnavailableState;
use crate::timers::TimerType;
use crate::timers::change::tests::{Call, TIMES, instants};
use crate::timers::datetime::CompactDateTime;
use crate::timers::test_support::setup_timer_manager;
use color_eyre::eyre::{Report, Result, bail, ensure, eyre};
use futures::future::join;
use quickcheck::{Arbitrary, Gen, QuickCheck, TestResult};
use serde_json::Value;
use std::collections::BTreeSet;
use std::mem::take;
use tokio::runtime::Builder;
use tokio::sync::watch;
use tokio::task::yield_now;

/// The error of a scripted handler failure.
const SCRIPTED: &str = "scripted failure";

/// One step of a handler call.
#[derive(Clone, Copy, Debug)]
enum Step {
    /// An application timer call.
    Call(Call),
    /// A read of the application timers.
    Read,
    /// A mid-handler commit, and a step that comes while its flush runs.
    Commit(During),
    /// A framework timer schedule at the time with this index.
    Framework(u8),
    /// A cancel of the context. Each later timer call fails.
    Cancel,
}

/// The step that comes while a commit's flush runs.
#[derive(Clone, Copy, Debug)]
enum During {
    Nothing,
    Call(Call),
    Read,
}

/// The steps of one handler call, and whether the call fails at its end.
#[derive(Clone, Debug)]
struct Attempt {
    steps: Vec<Step>,
    fails: bool,
}

/// The handler calls of one key, one attempt each.
#[derive(Clone, Debug)]
struct Attempts(Vec<Attempt>);

impl Arbitrary for Step {
    fn arbitrary(g: &mut Gen) -> Self {
        match u8::arbitrary(g) % 9 {
            0 => Self::Read,
            1 => Self::Commit(match u8::arbitrary(g) % 3 {
                0 => During::Nothing,
                1 => During::Read,
                _ => During::Call(Call::arbitrary(g)),
            }),
            2 => Self::Framework(u8::arbitrary(g) % TIMES as u8),
            3 => Self::Cancel,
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

/// Runs each attempt through the leaf over one key, then a schedule through
/// the attempt's context, and checks the store against the model.
async fn run(attempts: Attempts) -> Result<()> {
    let (_stream, manager, shutdown) = setup_timer_manager().await?;
    let instants = instants()?;
    let key = Key::from("held");
    let mut stored = BTreeSet::new();
    let mut leaked = None;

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
        let held = &mut stored.clone();
        let leak = &mut leaked;
        let result = Box::pin(attempt(&(), context, |context| async move {
            *leak = Some(context.clone());
            for step in steps {
                match step {
                    Step::Call(call) => make(&context, instants, held, call).await?,
                    Step::Cancel => context.cancel(),
                    Step::Read | Step::Framework(_) if context.should_cancel() => {}
                    Step::Read => read(&context, instants, held).await?,
                    Step::Commit(during) => {
                        committed.clone_from(held);
                        let during = async {
                            yield_now().await;
                            match during {
                                During::Call(call) => make(&context, instants, held, call).await,
                                During::Read if !context.should_cancel() => {
                                    read(&context, instants, held).await
                                }
                                During::Read | During::Nothing => Ok(()),
                            }
                        };
                        let (applied, during) = join(apply(&context), during).await;
                        applied?;
                        during?;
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
            }
            if fails {
                bail!(SCRIPTED);
            }
            Ok(take(held))
        }))
        .await;

        stored = match result {
            Ok(flushed) => flushed.into_parts().0,
            Err(AttemptError::Handler(error)) if error.to_string() == SCRIPTED => written,
            Err(AttemptError::Handler(error)) => return Err(error),
            Err(AttemptError::Phase { failure, .. }) => bail!("a phase failed: {failure}"),
        };
        if let Some(context) = leaked.take()
            && !context.should_cancel()
        {
            issue(&context, instants, Call::Schedule(0)).await?;
            stored.insert(0);
        }
        let mut rows = manager.scheduled_times(key, TimerType::Application).await?;
        rows.sort_unstable();
        let expected = times(&stored, instants);
        ensure!(rows == expected, "stored {rows:?}, model {expected:?}");
    }
    Ok(())
}

/// Reads the application timers through `context`, and checks them against
/// the model set `held`.
async fn read<C: EventContext>(
    context: &C,
    instants: &[CompactDateTime; TIMES],
    held: &BTreeSet<u8>,
) -> Result<()> {
    let read = context
        .scheduled(TimerType::Application)
        .await
        .map_err(|error| eyre!("{error}"))?;
    ensure!(
        read == times(held, instants),
        "read {read:?}, held {held:?}"
    );
    Ok(())
}

/// Makes `call` through `context`, and applies it to the model set `held`.
/// On a cancelled context, the call must fail and change nothing.
async fn make<C: EventContext>(
    context: &C,
    instants: &[CompactDateTime; TIMES],
    held: &mut BTreeSet<u8>,
    call: Call,
) -> Result<()> {
    let issued = issue(context, instants, call).await;
    if context.should_cancel() {
        ensure!(issued.is_err(), "a call on a cancelled context held");
    } else {
        issued?;
        change(held, call);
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

/// A commit whose timer flush fails puts the change back, so the end of the
/// successful call applies it.
#[tokio::test]
async fn failed_commit_keeps_the_timer_change() -> Result<()> {
    let outer = MockEventContext::new()
        .with_timer_failures(1, ErrorCategory::Transient)
        .with_session(UnavailableState::<Value>::new());
    let time = instants()?[0];
    let result = attempt(&(), outer.clone(), |context| async move {
        context.schedule(time, TimerType::Application).await?;
        ensure!(apply(&context).await.is_err(), "the commit did not fail");
        Ok(())
    })
    .await;
    ensure!(result.is_ok(), "the attempt failed");
    let stored = outer.durable_scheduled(TimerType::Application);
    ensure!(stored == [time], "the store holds {stored:?}");
    Ok(())
}
