//! The order in which the fold reads the dedup store, pulls the records of a
//! run, and calls them.

use std::sync::Arc;
use std::time::Duration;

use color_eyre::eyre::{Result, ensure};
use parking_lot::Mutex;
use quickcheck::{Arbitrary, Gen, QuickCheck};
use tokio::time::timeout;
use uuid::Uuid;

use crate::consumer::message::{ConsumerMessageValue, ConsumerRecord};
use crate::consumer::middleware::deduplication::DeduplicationHandler;
use crate::consumer::middleware::run::{Cut, RunHandler, RunOutcome, SplitCause, Stop};
use crate::consumer::middleware::tests::test_support::{
    MockEventContext, create_test_message_from, paused,
};
use crate::state::tests::support::UnavailableState;
use crate::{Key, Offset};

use harness::{Calls, Event, Reads, Shared, Source, Step};

mod harness;

/// The deadline of one run of the fold. Time is paused, so a run that waits
/// forever fails at once.
const HANG_GUARD: Duration = Duration::from_secs(30);

/// How a run ended, without its source and outputs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Shape {
    Split(SplitCause, usize),
    Rerun(usize),
    Abandoned(usize),
    Ended(usize, Option<Stopped>),
}

/// Why a run that ended stopped.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stopped {
    Cut(Cut),
    Failed,
}

/// A generated run: the step of each record, and the count of later ids that
/// the source knows before the run.
#[derive(Clone, Debug)]
struct Case {
    steps: Vec<Step>,
    known: usize,
}

impl Arbitrary for Case {
    fn arbitrary(g: &mut Gen) -> Self {
        let choices = [
            Step::Pass,
            Step::Pass,
            Step::Pass,
            Step::Pass,
            Step::Discarded,
            Step::Kept,
            Step::Unsettled,
            Step::Terminal,
            Step::DrainBefore,
            Step::DrainAfter,
            Step::DrainInRead,
            Step::DrainInTransition,
            Step::Seen,
            Step::Unreadable,
            Step::Repeat,
        ];
        let length = 1 + usize::arbitrary(g) % 8;
        let steps = (0..length)
            .map(|_| *g.choose(&choices).unwrap_or(&Step::Pass))
            .collect();
        let known = usize::arbitrary(g) % length;
        Self { steps, known }
    }

    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        let known = self.known;
        let shorter = (1..self.steps.len())
            .rev()
            .map(move |length| (length, known));
        let fewer = (0..known).map(|known| (usize::MAX, known));
        let steps = self.steps.clone();
        Box::new(shorter.chain(fewer).map(move |(length, known)| {
            let steps: Vec<_> = steps.iter().copied().take(length).collect();
            let known = known.min(steps.len() - 1);
            Self { steps, known }
        }))
    }
}

impl Case {
    /// The dedup id of each record. A repeat takes the id of the record
    /// before it.
    fn ids(&self) -> Vec<Uuid> {
        let mut ids: Vec<Uuid> = Vec::with_capacity(self.steps.len());
        for (index, &step) in self.steps.iter().enumerate() {
            let id = match ids.last() {
                Some(&last) if step == Step::Repeat => last,
                _ => Uuid::from_u128(index as u128 + 1),
            };
            ids.push(id);
        }
        ids
    }

    /// The ids of the records with `step`.
    fn with(&self, step: Step) -> Arc<[Uuid]> {
        let steps = self.steps.iter().zip(self.ids());
        let ids = steps.filter(|&(&at, _)| at == step);
        ids.map(|(_, id)| id).collect()
    }
}

/// The fold reads the head's id and the known ids in one wave, and reads
/// each later id that is not known before its call. It pulls a later record
/// only after the call before it returned an output that settles its event,
/// and it pulls no record after the run stops. Each call gets the id of its
/// own record. A cut before the pull, a cut after the pull, a failed call,
/// a failed read, and an output that does not settle each stop the run where
/// the model says. No later call starts after a drain starts, also when the
/// drain starts during a read or during the call transition. A drain during
/// the wave abandons the run before the head's call.
#[test]
fn prop_fold_pulls_after_each_settled_call() {
    let property = |case: Case| paused(fold(case));
    QuickCheck::new().quickcheck(property as fn(Case) -> Result<()>);
}

/// A drain that starts while the fold waits for the session gate starts no
/// call for the next record, whether the fold reads its id or knows it. The
/// call before it settles.
#[test]
fn drain_during_the_call_transition_starts_no_call() -> Result<()> {
    paused(async {
        for known in [0, 1] {
            let steps = vec![Step::Pass, Step::DrainInTransition];
            drained_once(&Case { steps, known }).await?;
        }
        Ok(())
    })
}

/// A drain that starts during the wave read abandons the run before the
/// head's call, so no call starts.
#[test]
fn drain_during_the_wave_starts_no_call() -> Result<()> {
    paused(async {
        let case = Case {
            steps: vec![Step::DrainInRead, Step::Pass],
            known: 1,
        };
        let (log, shape) = run(&case).await?;
        let calls = log.iter().filter(|event| matches!(event, Event::Call(..)));
        ensure!(calls.count() == 0, "a drained run made the calls {log:?}");
        ensure!(
            shape == Shape::Abandoned(0),
            "a drained run ended as {shape:?}"
        );
        Ok(())
    })
}

/// A drain that starts during the read of a later id starts no call for
/// that record. The call before it settles. With no drain, both calls run.
#[test]
fn drain_during_a_later_read_starts_no_call() -> Result<()> {
    paused(async {
        let drained = Case {
            steps: vec![Step::Pass, Step::DrainInRead],
            known: 0,
        };
        drained_once(&drained).await?;

        let control = Case {
            steps: vec![Step::Pass, Step::Pass],
            known: 0,
        };
        let (_, shape) = run(&control).await?;
        ensure!(shape == Shape::Ended(2, None), "the run ended as {shape:?}");
        Ok(())
    })
}

/// Runs `case`, whose second record sees a drain, and checks that only the
/// head's call ran and settled.
async fn drained_once(case: &Case) -> Result<()> {
    let (log, shape) = run(case).await?;
    let calls = log.iter().filter(|event| matches!(event, Event::Call(..)));
    ensure!(calls.count() == 1, "a drained run made the calls {log:?}");
    let cut = Shape::Ended(1, Some(Stopped::Cut(Cut::Draining)));
    ensure!(shape == cut, "a drained run ended as {shape:?}");
    Ok(())
}

/// Runs `case` through the fold, and checks its log and its outcome against
/// the model.
async fn fold(case: Case) -> Result<()> {
    let (log, shape) = run(&case).await?;
    let (model_log, model_shape) = model(&case);
    ensure!(log == model_log, "log {log:?}, model {model_log:?}");
    ensure!(shape == model_shape, "end {shape:?}, model {model_shape:?}");
    Ok(())
}

/// Runs `case` through the fold, and returns its log and how it ended.
async fn run(case: &Case) -> Result<(Vec<Event>, Shape)> {
    let steps: Arc<[Step]> = Arc::from(case.steps.as_slice());
    let shared = Arc::new(Mutex::new(Shared::default()));
    let state = UnavailableState::new();
    let key: Key = Arc::from("key");
    let records = (0..steps.len())
        .map(|index| {
            let value = ConsumerMessageValue {
                key: key.clone(),
                offset: index as Offset,
                ..ConsumerMessageValue::default()
            };
            create_test_message_from(value).map(ConsumerRecord::Message)
        })
        .collect::<Result<_>>()?;
    let source = Source {
        steps: Arc::clone(&steps),
        records,
        ids: case.ids(),
        known: case.known,
        given: 1,
        key,
        state: state.clone(),
        shared: Arc::clone(&shared),
    };
    let handler = DeduplicationHandler {
        inner: Calls {
            steps,
            shared: Arc::clone(&shared),
        },
        store: Reads {
            seen: case.with(Step::Seen),
            unreadable: case.with(Step::Unreadable),
            drains: case.with(Step::DrainInRead),
            shared: Arc::clone(&shared),
        },
    };

    let context = MockEventContext::new().with_session(state);
    let ran = timeout(HANG_GUARD, handler.on_run(context, source)).await?;
    let shape = match ran {
        RunOutcome::Ended { outputs, stop, .. } => {
            let stopped = stop.map(|stop| match stop {
                Stop::Cut(cut) => Stopped::Cut(cut),
                Stop::Failed(..) => Stopped::Failed,
            });
            Shape::Ended(outputs.rest.len() + 1, stopped)
        }
        RunOutcome::Split { cause, results, .. } => Shape::Split(cause, results.len()),
        RunOutcome::Rerun { results, .. } => Shape::Rerun(results.len()),
        RunOutcome::Abandoned { results, .. } => Shape::Abandoned(results.len()),
    };
    let log = shared.lock().log.clone();
    Ok((log, shape))
}

/// The log and the outcome of `case`, by the rules of the fold. No later call
/// starts after the partition drains, and a drain in the wave abandons the
/// run before the head's call.
fn model(case: &Case) -> (Vec<Event>, Shape) {
    let ids = case.ids();
    let (seen, unreadable) = (case.with(Step::Seen), case.with(Step::Unreadable));
    let filtered = |id: &Uuid| seen.contains(id) || unreadable.contains(id);
    let drains = case.with(Step::DrainInRead);
    let wave = &ids[..=case.known];
    let mut log: Vec<_> = wave.iter().copied().map(Event::Read).collect();
    if wave.iter().any(filtered) {
        return (log, Shape::Split(SplitCause::Dedup, 0));
    }
    if wave.iter().any(|id| drains.contains(id)) {
        return (log, Shape::Abandoned(0));
    }
    let mut drained = false;
    log.extend([Event::Call(0, ids[0]), Event::Return(0)]);
    match case.steps[0] {
        Step::Discarded | Step::Kept => return (log, Shape::Split(SplitCause::CallFailed, 1)),
        Step::Unsettled => return (log, Shape::Split(SplitCause::Bypassed, 1)),
        Step::Terminal => return (log, Shape::Abandoned(1)),
        Step::Pass
        | Step::DrainBefore
        | Step::DrainAfter
        | Step::DrainInRead
        | Step::DrainInTransition
        | Step::Seen
        | Step::Unreadable
        | Step::Repeat => {}
    }

    for (index, &step) in case.steps.iter().enumerate().skip(1) {
        let id = ids[index];
        drained |= step == Step::DrainBefore;
        let cut = if drained {
            Some(Cut::Draining)
        } else {
            log.push(Event::Next(index));
            drained |= step == Step::DrainAfter;
            let read = !wave[1..].contains(&id);
            if drained {
                Some(Cut::Draining)
            } else {
                if read {
                    log.push(Event::Read(id));
                    drained |= drains.contains(&id);
                }
                if read && filtered(&id) {
                    Some(Cut::DedupCheck)
                } else if ids[..index].contains(&id) {
                    Some(Cut::Repeated)
                } else if drained || step == Step::DrainInTransition {
                    Some(Cut::Draining)
                } else {
                    None
                }
            }
        };
        if let Some(cut) = cut {
            log.push(Event::End(index));
            return (log, Shape::Ended(index, Some(Stopped::Cut(cut))));
        }
        log.extend([Event::Call(index, id), Event::Return(index)]);
        match step {
            Step::Discarded => {
                log.extend([Event::Discard(index), Event::End(index)]);
                return (log, Shape::Ended(index, Some(Stopped::Failed)));
            }
            Step::Kept => {
                log.push(Event::Discard(index));
                return (log, Shape::Rerun(index + 1));
            }
            Step::Unsettled => return (log, Shape::Rerun(index + 1)),
            Step::Terminal => return (log, Shape::Abandoned(index + 1)),
            Step::Pass
            | Step::DrainBefore
            | Step::DrainAfter
            | Step::DrainInRead
            | Step::DrainInTransition
            | Step::Seen
            | Step::Unreadable
            | Step::Repeat => {}
        }
    }
    let ran = case.steps.len();
    log.push(Event::End(ran));
    (log, Shape::Ended(ran, None))
}
