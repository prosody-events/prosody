//! The phases of one attempt against a one-attempt model, and the lifecycle
//! of every object across attempts that end in any way.

use super::foreign::Erased;
use super::{
    Call, Context, Handles, Log, OBJECTS, ProbeError, Steps, context, drain, outcome, subscribe,
    vote,
};
use crate::batch::tables::Tables;
use crate::batch::{AttemptError, BatchConfigurationError, BatchFailure, Holding, PhaseFailure};
use crate::consumer::event_context::EventContext;
use crate::error::{ClassifyError, ErrorCategory};
use crate::state::session::StageVote;
use crate::test_util::{CapturedEvents, capture_events};
use futures::{FutureExt, poll};
use quickcheck::{Arbitrary, Gen, QuickCheck, TestResult};
use std::pin::pin;
use std::task::Poll;
use tokio::runtime::Builder;
use tracing::Level;

/// The warning of a failed `abort` or `post_flush`. Each probe object ends
/// without error, so this warning marks a call that Prosody must not make: a
/// second end of one object, or the end of an absent method.
const FAILED_END: &str = "failed in its last call";

/// The path from a handler to the probe objects: a Rust batch, or the batch
/// of a language client over a fake client object. It stays apart from the
/// lane `Subject`, because the two share no method.
pub(super) trait Subject {
    /// The handles of a probe subscription.
    type Handles;

    /// The tables of a probe subscription.
    type Tables: Tables;

    /// The category that a `Terminal` failure of a step reports.
    const TERMINAL: ErrorCategory;

    /// Whether the drop of an object that no landed flush covers runs its
    /// abort.
    const DROP_ABORTS: bool;

    /// Registers one probe subscription with one row.
    fn subscribe(
        steps: [Steps; OBJECTS],
        log: &Log,
    ) -> Result<(Self::Handles, Self::Tables), BatchConfigurationError>;

    /// Accesses the object of definition `id`, and drops the guard.
    async fn access(
        context: &Holding<Context, ()>,
        handles: &Self::Handles,
        id: usize,
    ) -> Result<(), ProbeError>;

    /// Whether the objects of definition `id` have the method of `call`.
    fn has(id: usize, call: Call) -> bool;
}

/// The probe objects as Rust batches.
struct Typed;

/// One attempt: the steps of each object, the definitions that the handler
/// uses, the handler's result, and the vote of keyed state. When the steps
/// are late, the handler cancels the attempt before it returns.
#[derive(Clone, Copy, Debug)]
struct Script {
    steps: [Steps; OBJECTS],
    used: [bool; OBJECTS],
    handler: Option<ErrorCategory>,
    vote: StageVote,
}

/// How an attempt ended.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Outcome {
    Ok,
    Handler(ErrorCategory),
    Batch(ErrorCategory),
    StageRejected,
    StageAbandoned,
    Lent,
}

/// A sequence of attempts on one subscription with one row. Each attempt
/// runs to its end, or its future drops after `polls` polls.
#[derive(Clone, Debug)]
struct Attempts(Vec<(Script, Option<u8>)>);

impl Subject for Typed {
    type Handles = Handles;
    type Tables = super::Tables;

    const DROP_ABORTS: bool = false;
    const TERMINAL: ErrorCategory = ErrorCategory::Terminal;

    fn subscribe(
        steps: [Steps; OBJECTS],
        log: &Log,
    ) -> Result<(Handles, super::Tables), BatchConfigurationError> {
        subscribe(steps, log)
    }

    async fn access(
        context: &Holding<Context, ()>,
        (a, b, c): &Handles,
        id: usize,
    ) -> Result<(), ProbeError> {
        let accessed = match id {
            0 => context.batch(a).map(drop).map_err(drop),
            1 => context.batch(b).map(drop).map_err(drop),
            _ => context.batch_async(c).await.map(drop).map_err(drop),
        };
        accessed.map_err(|()| ProbeError(ErrorCategory::Terminal))
    }

    fn has(_id: usize, _call: Call) -> bool {
        true
    }
}

impl Script {
    /// Whether the steps return only after the cancel signal fired.
    fn late(&self) -> bool {
        self.steps.iter().any(|steps| steps.late)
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
        let used = |id: usize| self.used[id];
        for id in (0..OBJECTS).filter(|&id| used(id)) {
            calls[id].push(Call::Made);
        }
        if let Some(category) = self.handler {
            for id in (0..OBJECTS).filter(|&id| used(id)) {
                calls[id].extend([Call::Abort, Call::Dropped]);
            }
            return (Outcome::Handler(category), only::<S>(calls));
        }

        let mut failures = Vec::new();
        let mut flushed = [false; OBJECTS];
        for id in (0..OBJECTS).filter(|&id| used(id)) {
            let steps = self.steps[id];
            let result = if steps.prepares {
                steps.prepare
            } else {
                steps.flush
            };
            calls[id].push(if steps.prepares {
                Call::PreFlush
            } else {
                Call::Flush
            });
            failures.extend(self.failure::<S>(result));
            flushed[id] = !steps.prepares && result.is_none();
        }
        let prepared = (0..OBJECTS).any(|id| used(id) && self.steps[id].prepares);
        let stage = match self.vote {
            StageVote::Ready => None,
            StageVote::Rejected => prepared.then_some(Outcome::StageRejected),
            StageVote::Abandoned => Some(Outcome::StageAbandoned),
        };
        if stage.is_none() && failures.is_empty() {
            for id in (0..OBJECTS).filter(|&id| used(id) && self.steps[id].prepares) {
                calls[id].push(Call::Flush);
                failures.extend(self.failure::<S>(self.steps[id].flush));
                flushed[id] = self.steps[id].flush.is_none();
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
        for id in (0..OBJECTS).filter(|&id| used(id)) {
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

impl Arbitrary for Script {
    fn arbitrary(g: &mut Gen) -> Self {
        let late = u8::arbitrary(g) % 4 == 0;
        Self {
            steps: [(); OBJECTS].map(|()| Steps {
                late,
                ..Steps::arbitrary(g)
            }),
            used: [(); OBJECTS].map(|()| bool::arbitrary(g)),
            handler: outcome(g),
            vote: vote(g),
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
                    (Script::arbitrary(g), polls)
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
/// of phase 1 returned. The most severe failure decides the category, and the
/// attempt's error classifies as the model's category. An error after the
/// cancel signal fired classifies `Transient`. No `abort` or `post_flush`
/// fails.
#[test]
fn prop_batch_attempt_equivalence() {
    QuickCheck::new().quickcheck(equivalence::<Typed> as fn(Script) -> TestResult);
}

/// [`prop_batch_attempt_equivalence`] through the batch of a language
/// client. A client error is never `Terminal`, and an absent method gets no
/// call.
#[test]
fn prop_foreign_batch_attempt_equivalence() {
    QuickCheck::new().quickcheck(equivalence::<Erased> as fn(Script) -> TestResult);
}

/// Across attempts that end in any way, also by a dropped future, Prosody
/// makes each object once per attempt and drops it once. No object both
/// aborts and reaches `post_flush`, and an object reaches `post_flush` only
/// after its flush. No `abort` or `post_flush` fails. Each attempt returns
/// its row and empties its slots, so the next attempt on the single row
/// starts at once.
#[test]
fn prop_batch_lifecycle() {
    QuickCheck::new().quickcheck(lifecycle::<Typed> as fn(Attempts) -> TestResult);
}

/// [`prop_batch_lifecycle`] through the batch of a language client. Each
/// object with `abort` whose flush did not land aborts once, also when the
/// future of its attempt drops.
#[test]
fn prop_foreign_batch_lifecycle() {
    QuickCheck::new().quickcheck(lifecycle::<Erased> as fn(Attempts) -> TestResult);
}

/// The equivalence of one scripted attempt with the model of subject `S`.
fn equivalence<S: Subject>(script: Script) -> TestResult {
    let runtime = match Builder::new_current_thread().enable_all().build() {
        Ok(runtime) => runtime,
        Err(error) => return TestResult::error(error.to_string()),
    };
    let log = Log::default();
    let (events, _captured) = capture_events(Level::WARN);
    // A client definition takes its runtime when it registers.
    let _entered = runtime.enter();
    let (handles, tables) = match S::subscribe(script.steps, &log) {
        Ok(subscribed) => subscribed,
        Err(error) => return TestResult::error(error.to_string()),
    };
    let (outcome, classified) = runtime.block_on(async {
        let ended = attempt::<S>(&tables, &handles, context(script.vote), &script).await;
        drain(&log).await;
        ended
    });

    let (expected, calls) = script.model::<S>();
    if outcome != expected {
        return TestResult::error(format!("outcome {outcome:?}, model {expected:?}"));
    }
    if classified != category(expected) {
        return TestResult::error(format!("{outcome:?} classified as {classified:?}"));
    }
    if let Some(failed) = failed_end(&events) {
        return TestResult::error(failed);
    }
    for (id, expected) in calls.iter().enumerate() {
        let actual = log.calls(id);
        if actual != *expected {
            return TestResult::error(format!("object {id}: {actual:?}, model {expected:?}"));
        }
    }
    let entries = log.entries();
    let last_prepare = entries
        .iter()
        .rposition(|(_, call)| *call == Call::PreFlush);
    let first_second = entries
        .iter()
        .position(|(id, call)| *call == Call::Flush && script.steps[*id].prepares);
    if let (Some(prepare), Some(flush)) = (last_prepare, first_second)
        && flush < prepare
    {
        return TestResult::error("a prepared object flushed before phase 1 ended");
    }
    TestResult::passed()
}

/// The lifecycle of each object of subject `S` across `attempts`.
fn lifecycle<S: Subject>(attempts: Attempts) -> TestResult {
    let runtime = match Builder::new_current_thread().enable_all().build() {
        Ok(runtime) => runtime,
        Err(error) => return TestResult::error(error.to_string()),
    };
    let log = Log::default();
    let (events, _captured) = capture_events(Level::WARN);
    let Some(steps) = attempts.0.first().map(|(script, _)| script.steps) else {
        return TestResult::discard();
    };
    let _entered = runtime.enter();
    let (handles, tables) = match S::subscribe(steps, &log) {
        Ok(subscribed) => subscribed,
        Err(error) => return TestResult::error(error.to_string()),
    };
    for (index, (script, polls)) in attempts.0.into_iter().enumerate() {
        // The objects take their steps from the first script, so the
        // handler cancels the attempt when those steps are late.
        let script = Script { steps, ..script };
        log.clear();
        let context = context(script.vote);
        let ended = runtime.block_on(async {
            let ended = {
                let mut attempt = pin!(attempt::<S>(&tables, &handles, context, &script));
                match polls {
                    None => Some(attempt.await),
                    Some(polls) => {
                        let mut ended = None;
                        for _ in 0..polls {
                            if let Poll::Ready(outcome) = poll!(attempt.as_mut()) {
                                ended = Some(outcome);
                                break;
                            }
                        }
                        ended
                    }
                }
            };
            drain(&log).await;
            ended
        });
        let entries = log.entries();
        for (id, object) in steps.iter().enumerate() {
            let calls = log.calls(id);
            let count = |call| calls.iter().filter(|made| **made == call).count();
            let made = count(Call::Made);
            if made > 1 || made != count(Call::Dropped) {
                return TestResult::error(format!("attempt {index}, object {id}: {calls:?}"));
            }
            let mut unflushed = calls.iter().take_while(|call| **call != Call::Flush);
            if count(Call::Abort) + count(Call::PostFlush) > 1
                || unflushed.any(|call| *call == Call::PostFlush)
            {
                return TestResult::error(format!("attempt {index}, object {id}: {calls:?}"));
            }
            if calls.last().is_some_and(|call| *call != Call::Dropped) {
                return TestResult::error(format!("attempt {index}, object {id}: {calls:?}"));
            }
            let landed = calls.contains(&Call::Flush) && object.flush.is_none();
            let owes = S::DROP_ABORTS && S::has(id, Call::Abort) && made == 1 && !landed;
            if owes && count(Call::Abort) != 1 {
                return TestResult::error(format!(
                    "attempt {index}, object {id} did not land and did not abort: {calls:?}"
                ));
            }
        }
        if ended.is_none() && entries.iter().any(|(_, call)| *call == Call::PostFlush) {
            return TestResult::error(format!("attempt {index} dropped after post_flush"));
        }
        if let Some(failed) = failed_end(&events) {
            return TestResult::error(format!("attempt {index}: {failed}"));
        }
        let free = tables
            .subscription()
            .and_then(|subscription| subscription.claim().now_or_never());
        if free.is_none() {
            return TestResult::error(format!("attempt {index} kept its row"));
        }
    }
    TestResult::passed()
}

/// Runs one scripted attempt of subject `S`, then calls `post_flush` of a
/// success. Returns the outcome and the category of the attempt's error.
async fn attempt<S: Subject>(
    tables: &S::Tables,
    handles: &S::Handles,
    context: Context,
    script: &Script,
) -> (Outcome, Option<ErrorCategory>) {
    let result = super::attempt(tables, context, |context| async move {
        for id in (0..OBJECTS).filter(|&id| script.used[id]) {
            S::access(&context, handles, id).await?;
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
            | PhaseFailure::Effect { category, .. } => Outcome::Batch(category),
            PhaseFailure::StageRejected => Outcome::StageRejected,
            PhaseFailure::StageAbandoned => Outcome::StageAbandoned,
            PhaseFailure::Lent { .. } => Outcome::Lent,
        },
    };
    (outcome, classified)
}

/// The count of [`FAILED_END`] warnings in `events`, when it is not zero.
fn failed_end(events: &CapturedEvents) -> Option<String> {
    let count = events.count(FAILED_END);
    (count > 0).then(|| format!("{count} calls of abort or post_flush failed"))
}

/// The calls of the model that subject `S` makes: none of an absent method.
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
        Outcome::Lent => Some(ErrorCategory::Transient),
    }
}
