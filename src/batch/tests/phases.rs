//! The phases of one attempt against a one-attempt model, and the lifecycle
//! of every object across attempts that end in any way.

use super::erased::Erased;
use super::probe::outcome;
use super::subject::{Subject, Typed};
use super::{
    Call, Context, Fault, Log, OBJECTS, PLAIN, ProbeError, Script, context, drain, no_failed_end,
    paused, status, within,
};
use crate::batch::tables::Tables;
use crate::batch::{AttemptError, BatchFailure, PhaseFailure};
use crate::consumer::event_context::EventContext;
use crate::error::{ClassifyError, ErrorCategory};
use crate::state::session::StageStatus;
use crate::test_util::capture_events;
use color_eyre::eyre::{OptionExt, WrapErr, ensure};
use futures::FutureExt;
use quickcheck::{Arbitrary, Gen, QuickCheck, TestResult};
use tracing::Level;

/// One scripted attempt. It names which objects prepare and the fault of each
/// object. It also names the definitions that the handler uses, the handler
/// result, and the stage result of keyed state. When a used fault is late, the
/// handler cancels the attempt before it returns.
#[derive(Clone, Copy, Debug)]
struct Attempt {
    prepares: [bool; OBJECTS],
    faults: [Fault; OBJECTS],
    used: [bool; OBJECTS],
    handler: Option<ErrorCategory>,
    status: StageStatus,
}

/// How an attempt ended.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Outcome {
    Ok,
    Handler(ErrorCategory),
    Batch(ErrorCategory),
    StageRejected,
    StageAbandoned,
    GuardAlive,
}

/// A sequence of attempts on one subscription with one row. Each attempt
/// runs to its end, or its future drops after that many yields.
#[derive(Clone, Debug)]
struct Attempts(Vec<(Attempt, Option<u8>)>);

impl Attempt {
    /// The scripts of the definitions.
    fn scripts(&self) -> [Script; OBJECTS] {
        self.prepares.map(|prepares| Script { prepares, ..PLAIN })
    }

    /// Whether the steps of a used object return only after the cancel
    /// signal fires.
    fn late(&self) -> bool {
        (0..OBJECTS).any(|id| self.used[id] && self.faults[id].late)
    }

    /// The category that subject `S` reports for a failed step. A late error
    /// classifies `Transient`.
    fn failure<S: Subject>(&self, category: Option<ErrorCategory>) -> Option<ErrorCategory> {
        category.map(|category| match category {
            _ if self.late() => ErrorCategory::Transient,
            ErrorCategory::Terminal => S::TERMINAL,
            category => category,
        })
    }

    /// The model of subject `S`: the outcome of the attempt, and the calls on
    /// each object.
    fn model<S: Subject>(&self) -> (Outcome, [Vec<Call>; OBJECTS]) {
        let mut calls: [Vec<Call>; OBJECTS] = Default::default();
        let used = || (0..OBJECTS).filter(|&id| self.used[id]);
        for id in used() {
            calls[id].push(Call::Made);
        }
        if let Some(category) = self.handler {
            for id in used() {
                calls[id].extend([Call::Abort, Call::Dropped]);
            }
            return (Outcome::Handler(category), only::<S>(calls));
        }

        let mut failures = Vec::new();
        let mut flushed = [false; OBJECTS];
        for id in used() {
            let (prepares, fault) = (self.prepares[id], self.faults[id]);
            let (call, result) = if prepares {
                (Call::PreFlush, fault.prepare)
            } else {
                (Call::Flush, fault.flush)
            };
            calls[id].push(call);
            failures.extend(self.failure::<S>(result));
            flushed[id] = !prepares && result.is_none();
        }
        let prepared = used().any(|id| self.prepares[id]);
        let stage = match self.status {
            StageStatus::Ready => None,
            StageStatus::Rejected => prepared.then_some(Outcome::StageRejected),
            StageStatus::Abandoned => Some(Outcome::StageAbandoned),
        };
        if stage.is_none() && failures.is_empty() {
            for id in used().filter(|&id| self.prepares[id]) {
                calls[id].push(Call::Flush);
                failures.extend(self.failure::<S>(self.faults[id].flush));
                flushed[id] = self.faults[id].flush.is_none();
            }
        }

        let batch = failures
            .into_iter()
            .max_by_key(|category| category.severity());
        let outcome = match (stage, batch) {
            (Some(stage), Some(batch))
                if category(stage).is_some_and(|stage| batch.severity() > stage.severity()) =>
            {
                Outcome::Batch(batch)
            }
            (Some(stage), _) => stage,
            (None, Some(batch)) => Outcome::Batch(batch),
            (None, None) => Outcome::Ok,
        };
        for id in used() {
            if outcome == Outcome::Ok {
                calls[id].push(Call::PostFlush);
            } else if !flushed[id] {
                calls[id].push(Call::Abort);
            }
            calls[id].push(Call::Dropped);
        }
        (outcome, only::<S>(calls))
    }
}

impl Arbitrary for Attempt {
    fn arbitrary(g: &mut Gen) -> Self {
        Self {
            prepares: [(); OBJECTS].map(|()| bool::arbitrary(g)),
            faults: [(); OBJECTS].map(|()| Fault::arbitrary(g)),
            used: [(); OBJECTS].map(|()| bool::arbitrary(g)),
            handler: outcome(g),
            status: status(g),
        }
    }
}

impl Arbitrary for Attempts {
    fn arbitrary(g: &mut Gen) -> Self {
        let len = usize::arbitrary(g) % 6 + 1;
        Self(
            (0..len)
                .map(|_| {
                    let polls = (u8::arbitrary(g) % 3 == 0).then(|| u8::arbitrary(g) % 8);
                    (Attempt::arbitrary(g), polls)
                })
                .collect(),
        )
    }

    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        Box::new(
            self.0
                .shrink()
                .filter(|attempts| !attempts.is_empty())
                .map(Self),
        )
    }
}

/// The attempt's outcome matches the model, and each object gets the calls
/// that the model gives it. A prepared object flushes only after every step
/// of phase 1 returns. The most severe failure decides the category, and the
/// error of the attempt classifies as the category of the model. An error
/// after the cancel signal has fired classifies `Transient`. No `abort` or
/// `post_flush` fails.
///
/// Do not fold this into `prop_attempt_stage_equivalence`: this harness has no
/// keyed state, dedup records, or hooks.
#[test]
fn prop_batch_attempt_equivalence() {
    QuickCheck::new().quickcheck(equivalence::<Typed> as fn(Attempt) -> TestResult);
}

/// [`prop_batch_attempt_equivalence`] through the batch of a language
/// client. A client error is never `Terminal`, and an absent method gets no
/// call.
#[test]
fn prop_erased_batch_attempt_equivalence() {
    QuickCheck::new().quickcheck(equivalence::<Erased> as fn(Attempt) -> TestResult);
}

/// In every attempt, including one whose future drops, Prosody makes each
/// object once and drops it once. The first step of an object is its prepare
/// exactly when its definition prepares. No object both aborts and reaches
/// `post_flush`, and an object reaches `post_flush` only after its flush.
///
/// In an attempt that ends, an object whose flush returned `Ok` never aborts,
/// and every other object that has `abort` aborts once. No `abort` or
/// `post_flush` fails. Each attempt returns its row and empties its slots, so
/// the next attempt on the single row starts immediately.
#[test]
fn prop_batch_lifecycle() {
    QuickCheck::new().quickcheck(lifecycle::<Typed> as fn(Attempts) -> TestResult);
}

/// [`prop_batch_lifecycle`] through the batch of a language client. An
/// attempt whose future drops also aborts each object with `abort` whose
/// flush did not complete.
#[test]
fn prop_erased_batch_lifecycle() {
    QuickCheck::new().quickcheck(lifecycle::<Erased> as fn(Attempts) -> TestResult);
}

/// The equivalence of one scripted attempt with the model of subject `S`.
fn equivalence<S: Subject>(script: Attempt) -> TestResult {
    let (events, _captured) = capture_events(Level::WARN);
    paused(async move {
        let log = Log::default();
        let (handles, tables) = S::subscribe(script.scripts(), &log)?;
        let (outcome, classified) =
            attempt::<S>(&tables, &handles, context(script.status), &script).await;
        drain(&log).await;

        let (expected, calls) = script.model::<S>();
        ensure!(
            outcome == expected,
            "outcome {outcome:?}, model {expected:?}"
        );
        ensure!(
            classified == category(expected),
            "{outcome:?} classified as {classified:?}"
        );
        no_failed_end(&events)?;
        for (id, expected) in calls.iter().enumerate() {
            let actual = log.calls(id);
            ensure!(
                actual == *expected,
                "object {id}: {actual:?}, model {expected:?}"
            );
        }
        let entries = log.entries();
        let last_prepare = entries
            .iter()
            .rposition(|entry| entry.call == Call::PreFlush);
        let first_second = entries
            .iter()
            .position(|entry| entry.call == Call::Flush && script.prepares[entry.def]);
        if let (Some(prepare), Some(flush)) = (last_prepare, first_second) {
            ensure!(
                prepare < flush,
                "a prepared object flushed before phase 1 ended"
            );
        }
        Ok(())
    })
}

/// The lifecycle of each object of subject `S` across `attempts`.
fn lifecycle<S: Subject>(attempts: Attempts) -> TestResult {
    let (events, _captured) = capture_events(Level::WARN);
    paused(async move {
        let log = Log::default();
        let first = attempts.0.first().ok_or_eyre("no attempt")?.0;
        let (handles, tables) = S::subscribe(first.scripts(), &log)?;
        for (index, (script, polls)) in attempts.0.into_iter().enumerate() {
            // The definitions prepare as the first attempt says.
            let script = Attempt {
                prepares: first.prepares,
                ..script
            };
            log.clear();
            let context = context(script.status);
            let ended = within(attempt::<S>(&tables, &handles, context, &script), polls).await;
            drain(&log).await;

            for (id, fault) in script.faults.iter().enumerate() {
                let calls = log.calls(id);
                let count = |call| calls.iter().filter(|made| **made == call).count();
                let made = count(Call::Made);
                let mut before_flush = calls.iter().take_while(|call| **call != Call::Flush);
                let broken = made > 1
                    || made != count(Call::Dropped)
                    || count(Call::Abort) + count(Call::PostFlush) > 1
                    || before_flush.any(|call| *call == Call::PostFlush)
                    || calls.last().is_some_and(|call| *call != Call::Dropped);
                ensure!(!broken, "attempt {index}, object {id}: {calls:?}");
                let step = calls
                    .iter()
                    .find(|call| matches!(call, Call::PreFlush | Call::Flush));
                ensure!(
                    step.is_none_or(|step| (*step == Call::PreFlush) == script.prepares[id]),
                    "attempt {index}, object {id} broke the prepare of its definition: {calls:?}"
                );
                let flushed_ok = calls.contains(&Call::Flush) && fault.flush.is_none();
                ensure!(
                    ended.is_none() || !flushed_ok || count(Call::Abort) == 0,
                    "attempt {index}, object {id} aborted after its flush returned Ok: {calls:?}"
                );
                let unflushed = (ended.is_some() || S::DROP_ABORTS)
                    && S::has(id, Call::Abort)
                    && made == 1
                    && !flushed_ok;
                ensure!(
                    !unflushed || count(Call::Abort) == 1,
                    "attempt {index}, object {id} had no completed flush and no abort: {calls:?}"
                );
            }
            let posted = log.count(Call::PostFlush) > 0;
            ensure!(
                ended.is_some() || !posted,
                "attempt {index} dropped after post_flush"
            );
            no_failed_end(&events).wrap_err_with(|| format!("attempt {index}"))?;
            let free = tables
                .subscription()
                .and_then(|subscription| subscription.claim().now_or_never());
            ensure!(free.is_some(), "attempt {index} kept its row");
        }
        Ok(())
    })
}

/// Runs one scripted attempt of subject `S`, then calls `post_flush` when the
/// attempt succeeds. Returns the outcome and the category of the attempt's
/// error.
async fn attempt<S: Subject>(
    tables: &S::Tables,
    handles: &S::Handles,
    context: Context,
    script: &Attempt,
) -> (Outcome, Option<ErrorCategory>) {
    let result = super::attempt(tables, context, |context| async move {
        for id in (0..OBJECTS).filter(|&id| script.used[id]) {
            S::hold(&context, handles, id, 0, script.faults[id]).await?;
        }
        if script.late() {
            context.cancel();
        }
        script
            .handler
            .map_or(Ok(()), |category| Err(ProbeError(category)))
    })
    .await;
    let classified = result.as_ref().err().map(ClassifyError::classify_error);
    let outcome = match result {
        Ok(flushed) => {
            S::Tables::post_flush(flushed.into_parts().1).await;
            Outcome::Ok
        }
        Err(AttemptError::Handler(error)) => Outcome::Handler(error.0),
        Err(AttemptError::Phase { failure, .. }) => match failure {
            PhaseFailure::Batch(BatchFailure { category, .. })
            | PhaseFailure::HeldWork { category, .. } => Outcome::Batch(category),
            PhaseFailure::StageRejected => Outcome::StageRejected,
            PhaseFailure::StageAbandoned => Outcome::StageAbandoned,
            PhaseFailure::GuardAlive { .. } => Outcome::GuardAlive,
        },
    };
    (outcome, classified)
}

/// The model calls that subject `S` makes. The result omits calls to absent
/// methods.
fn only<S: Subject>(mut calls: [Vec<Call>; OBJECTS]) -> [Vec<Call>; OBJECTS] {
    for (id, calls) in calls.iter_mut().enumerate() {
        calls.retain(|&call| S::has(id, call));
    }
    calls
}

/// The category of each outcome, written apart from the classification code.
fn category(outcome: Outcome) -> Option<ErrorCategory> {
    match outcome {
        Outcome::Ok => None,
        Outcome::Handler(category) | Outcome::Batch(category) => Some(category),
        Outcome::StageRejected => Some(ErrorCategory::Permanent),
        Outcome::StageAbandoned => Some(ErrorCategory::Terminal),
        Outcome::GuardAlive => Some(ErrorCategory::Transient),
    }
}
