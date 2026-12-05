//! The phases of one attempt against a one-attempt model, and the lifecycle
//! of every object across attempts that end in any way.

use super::{
    Call, Context, Handles, Log, OBJECTS, ProbeError, Steps, Tables, context, outcome, subscribe,
    vote,
};
use crate::batch::tables::Tables as _;
use crate::batch::{AttemptError, BatchFailure, PhaseFailure};
use crate::consumer::event_context::EventContext;
use crate::error::{ClassifyError, ErrorCategory};
use crate::state::session::StageVote;
use futures::{FutureExt, poll};
use quickcheck::{Arbitrary, Gen, QuickCheck, TestResult};
use std::pin::pin;
use std::task::Poll;
use tokio::runtime::Builder;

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

impl Script {
    /// Whether the steps return only after the cancel signal fired.
    fn late(&self) -> bool {
        self.steps.iter().any(|steps| steps.late)
    }

    /// The category of a failed step. A late error classifies `Transient`.
    fn failure(&self, category: Option<ErrorCategory>) -> Option<ErrorCategory> {
        category.map(|category| {
            if self.late() {
                ErrorCategory::Transient
            } else {
                category
            }
        })
    }

    /// The model: the outcome of the attempt, and the calls on each object.
    fn model(&self) -> (Outcome, [Vec<Call>; OBJECTS]) {
        let mut calls: [Vec<Call>; OBJECTS] = Default::default();
        let used = |id: usize| self.used[id];
        for id in (0..OBJECTS).filter(|&id| used(id)) {
            calls[id].push(Call::Made);
        }
        if let Some(category) = self.handler {
            for id in (0..OBJECTS).filter(|&id| used(id)) {
                calls[id].extend([Call::Abort, Call::Dropped]);
            }
            return (Outcome::Handler(category), calls);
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
            failures.extend(self.failure(result));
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
                failures.extend(self.failure(self.steps[id].flush));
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
        (outcome, calls)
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
/// cancel signal fired classifies `Transient`.
#[test]
fn prop_batch_attempt_equivalence() {
    fn property(script: Script) -> TestResult {
        let runtime = match Builder::new_current_thread().enable_all().build() {
            Ok(runtime) => runtime,
            Err(error) => return TestResult::error(error.to_string()),
        };
        let log = Log::default();
        let (handles, tables) = match subscribe(script.steps, &log) {
            Ok(subscribed) => subscribed,
            Err(error) => return TestResult::error(error.to_string()),
        };
        let (outcome, classified) =
            runtime.block_on(attempt(&tables, &handles, context(script.vote), &script));

        let (expected, calls) = script.model();
        if outcome != expected {
            return TestResult::error(format!("outcome {outcome:?}, model {expected:?}"));
        }
        if classified != category(expected) {
            return TestResult::error(format!("{outcome:?} classified as {classified:?}"));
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
    QuickCheck::new().quickcheck(property as fn(Script) -> TestResult);
}

/// Across attempts that end in any way, also by a dropped future, Prosody
/// makes each object once per attempt and drops it once. No object both
/// aborts and reaches `post_flush`, and an object reaches `post_flush` only
/// after its flush. Each attempt returns its row and empties its slots, so
/// the next attempt on the single row starts at once.
#[test]
fn prop_batch_lifecycle() {
    fn property(attempts: Attempts) -> TestResult {
        let runtime = match Builder::new_current_thread().enable_all().build() {
            Ok(runtime) => runtime,
            Err(error) => return TestResult::error(error.to_string()),
        };
        let log = Log::default();
        let Some(steps) = attempts.0.first().map(|(script, _)| script.steps) else {
            return TestResult::discard();
        };
        let (handles, tables) = match subscribe(steps, &log) {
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
                let mut attempt = pin!(attempt(&tables, &handles, context, &script));
                let Some(polls) = polls else {
                    return Some(attempt.await);
                };
                for _ in 0..polls {
                    if let Poll::Ready(outcome) = poll!(attempt.as_mut()) {
                        return Some(outcome);
                    }
                }
                None
            });
            let entries = log.entries();
            for id in 0..OBJECTS {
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
            }
            if ended.is_none() && entries.iter().any(|(_, call)| *call == Call::PostFlush) {
                return TestResult::error(format!("attempt {index} dropped after post_flush"));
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
    QuickCheck::new().quickcheck(property as fn(Attempts) -> TestResult);
}

/// Runs one scripted attempt, then calls `post_flush` of a success. Returns
/// the outcome and the category of the attempt's error.
async fn attempt(
    tables: &Tables,
    handles: &Handles,
    context: Context,
    script: &Script,
) -> (Outcome, Option<ErrorCategory>) {
    let (a, b, c) = handles;
    let result = super::attempt(tables, context, |context| async move {
        for (handle, used) in [a, b].into_iter().zip(script.used) {
            if used {
                drop(
                    context
                        .batch(handle)
                        .map_err(|_| ProbeError(ErrorCategory::Terminal))?,
                );
            }
        }
        if script.used[2] {
            drop(
                context
                    .batch_async(c)
                    .await
                    .map_err(|_| ProbeError(ErrorCategory::Terminal))?,
            );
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
            Tables::post_flush(flushed.into_parts().1).await;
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
