//! Mid-handler commits and the end of the attempt flush the held work
//! through the hold gate: sends against a model producer, timer calls
//! against the mock timer store, and a probe object.

mod model;
mod script;

use super::hold::STEPS;
use super::{
    Call, Context, Log, Make, ProbeError, apply, attempt, attempt_with, context, subscribe,
};
use crate::batch::effects::Sends;
use crate::batch::signal::Clock;
use crate::batch::{
    AttemptError, Flushed, Handle, HoldError, HoldSendError, Holding, PhaseFailure,
};
use crate::consumer::event_context::EventContext;
use crate::consumer::middleware::tests::test_support::MockEventContext;
use crate::state::access::StateAccessError;
use crate::state::session::StageVote;
use crate::state::tests::support::UnavailableState;
use crate::timers::TimerType;
use crate::timers::datetime::CompactDateTime;
use color_eyre::eyre::{Report, Result, bail, ensure, eyre};
use futures::future::{join, join3};
use futures::poll;
use model::{Answer, Model, record};
use quickcheck::{QuickCheck, TestResult};
use script::{Ledger, Op, Script, Step};
use serde_json::{Value, json};
use std::cell::RefCell;
use std::fmt::Display;
use std::pin::pin;
use std::task::Poll;
use std::time::Duration;
use tokio::runtime::Builder;
use tokio::select;
use tokio::task::yield_now;
use tokio::time::{sleep, timeout};

/// The topic of every held record.
const TOPIC: &str = "effects";

/// The key of every held record.
const KEY: &str = "key";

/// The paused time after which the attempts of one script count as hung. A
/// commit that never gets its answer then fails the property at once.
const HANG: Duration = Duration::from_secs(3600);

/// The context that a leaf without a producer gives to the handler.
type Bare = Holding<Context, ()>;

/// The context that the leaf gives to the handler of the property.
type Held = Holding<Context, Model>;

/// What the steps of one attempt share: the producer, the context that
/// holds the timer store, the probe object and its log, and the ledger.
struct Harness<'a> {
    model: &'a Model,
    outer: &'a Context,
    log: &'a Log,
    probe: &'a Handle<Make>,
    ledger: &'a RefCell<Ledger>,
    clean: bool,
}

/// Mid-handler commits and the end of the attempt flush each held record and
/// timer call once, in order, and the first failed commit fails the attempt.
///
/// Each attempt runs the script on one session, until one succeeds. A
/// commit flushes the work so far while `during` operations and a `twin`
/// commit come. The handler can drop a commit during its flush, and can end
/// with a commit that it does not await. Timer writes can fail.
///
/// The checks:
/// - A commit that returns `Ok` finds each record before its start
///   confirmed, the timers of a call since its start in the store, and the
///   probe object flushed again when the attempt used it.
/// - A read gives the held timers.
/// - Each flush enqueues in call order, and no id is confirmed twice.
/// - After a failed commit, each later commit and the attempt fail with its
///   error, and the probe object aborts.
/// - A successful attempt confirmed each expected record, its store holds
///   the held timers, and the probe object flushed at its end.
/// - An attempt that fails at its end aborts the probe object after its
///   prepare, without a flush.
/// - After the call and in the next attempt, a send, a commit, and an access
///   through the attempt's context fail `Terminated`.
/// - Without a fault, a stop, or a guard, each commit and the first attempt
///   succeed, and the producer accepts exactly the expected records.
/// - The attempts end.
#[test]
fn prop_commits_follow_the_model() {
    fn prop(script: Script) -> TestResult {
        let runtime = Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build();
        let result = runtime
            .map_err(Into::into)
            .and_then(|runtime| runtime.block_on(async { timeout(HANG, run(script)).await })?);
        match result {
            Ok(()) => TestResult::passed(),
            Err(error) => TestResult::error(format!("{error:?}")),
        }
    }

    QuickCheck::new().quickcheck(prop as fn(Script) -> TestResult);
}

/// A delivery that is ready when the signal fires completes, so its record
/// enters the duplicate cache, and the next flush skips it. The signal fires
/// while the second record waits for queue room. The delivery of the first
/// record then wakes once, so the wait sees the signal before the delivery
/// is ready.
#[tokio::test]
async fn a_ready_delivery_outlives_the_signal() -> Result<()> {
    let context: Context = MockEventContext::new().with_shutdown();
    let sends = || {
        let mut sends = Sends::default();
        sends.push(record(TOPIC.into(), KEY, 0, Some(0)));
        sends.push(record(TOPIC.into(), KEY, 1, Some(1)));
        sends
    };
    for _ in 0..32_u8 {
        let model = Model::new(&[Answer::Delivers(0), Answer::Full], None);
        let clock = Clock::default();
        let stopped = {
            let flush = pin!(sends().flush(&model, clock.signal()));
            clock.watch(&context, Duration::ZERO, flush).await
        };
        ensure!(stopped.is_err(), "the flush did not stop");
        sends().flush(&model, Clock::default().signal()).await?;
        let flushes = model.flushes();
        ensure!(flushes == [[0], [1]], "the flushes sent {flushes:?}");
    }
    Ok(())
}

/// A leaf without a producer refuses each send and excise.
#[tokio::test]
async fn sends_without_a_producer_fail_unregistered() -> Result<()> {
    let result = attempt(&(), context(StageVote::Ready), |context: Bare| async move {
        let sent = context.send(TOPIC.into(), KEY, json!({ "tag": 0_u8 }));
        let excised = context.excise(TOPIC.into(), KEY);
        Ok::<_, ProbeError>((sent, excised))
    })
    .await;
    let Ok(flushed) = result else {
        bail!("the attempt failed");
    };
    let (sent, excised) = flushed.into_parts().0;
    ensure!(sent == Err(HoldError::Unregistered));
    ensure!(excised == Err(HoldError::Unregistered));
    Ok(())
}

/// Runs the attempts of `script` against the model and checks the broker,
/// the timer store, and the probe object.
async fn run(script: Script) -> Result<()> {
    let clean = script.stop.is_none()
        && script.faults == 0
        && script
            .answers
            .iter()
            .all(|answer| matches!(answer, Answer::Delivers(_)));
    let model = Model::new(
        &script.answers,
        script.timeout.map(|ms| Duration::from_millis(ms.into())),
    );
    let outer: Context =
        MockEventContext::new().with_timer_failures(script.faults.into(), script.category);
    let log = Log::default();
    let ((_, probe, _), tables) = subscribe(STEPS, &log);
    let mut state = UnavailableState::new();
    let mut previous: Option<Held> = None;

    for attempt in 0..script.answers.len() + usize::from(script.faults) + 2 {
        model.clear();
        log.clear();
        outer.uncancel();
        let context = outer.clone().with_session(state.clone());
        let stop = script.stop.filter(|_| attempt == 0);
        let cancel = {
            let context = context.clone();
            async move {
                if let Some(ms) = stop {
                    sleep(Duration::from_millis(ms.into())).await;
                    context.cancel();
                }
            }
        };
        let ledger = RefCell::new(Ledger::new(attempt, &stored(&outer))?);
        let harness = Harness {
            model: &model,
            outer: &outer,
            log: &log,
            probe: &probe,
            ledger: &ledger,
            clean,
        };
        let outside = context.clone();
        let (mut tail, mut waits) = (pin!(apply(&outside)), script.tail.is_some());
        let (late, kept) = (previous.take(), &mut previous);
        let (pending, waiting) = (&mut tail, &mut waits);
        let (harness, script) = (&harness, &script);
        let handler = |context: Held| async move {
            if let Some(late) = late {
                harness.late(&late).await?;
            }
            *kept = Some(context.clone());
            harness.steps(&context, &script.steps, attempt == 0).await?;
            drop(context.batch(harness.probe)?);
            // After a failed commit, the tail commit fails at once.
            if let Some(served) = script.tail {
                if let Poll::Ready(answer) = poll!(pending.as_mut()) {
                    *waiting = false;
                    harness.ledger.borrow_mut().observe(answer, false, clean)?;
                } else if served {
                    yield_now().await;
                }
            }
            Ok(())
        };
        let (result, ()) = join(attempt_with(&tables, &model, context, handler), cancel).await;

        if waits {
            let Poll::Ready(answer) = poll!(tail.as_mut()) else {
                bail!("the tail commit outlived the call");
            };
            ensure!(
                matches!(answer, Err(StateAccessError::Terminated)),
                "the tail commit gave {answer:?}"
            );
        }
        if let Some(previous) = &previous {
            harness.late(previous).await?;
        }
        if harness.check(result)? {
            return Ok(());
        }
        state = state.next_attempt();
    }
    bail!("no attempt succeeded")
}

impl Harness<'_> {
    /// Checks a context whose handler call returned. A hook and a leaked
    /// task see it. Its send, commit, and access fail `Terminated`, so they
    /// hold and flush nothing.
    async fn late(&self, late: &Held) -> Result<()> {
        let sent = send(late, 0, None);
        ensure!(matches!(
            sent,
            Err(HoldSendError::Hold(HoldError::Terminated))
        ));
        let answer = apply(late).await;
        ensure!(
            matches!(answer, Err(StateAccessError::Terminated)),
            "a late commit gave {answer:?}"
        );
        ensure!(late.batch(self.probe).map(drop) == Err(HoldError::Terminated));
        Ok(())
    }

    /// Runs `steps` through `context`. A guard of a commit is taken only in
    /// the `first` attempt.
    async fn steps(&self, context: &Held, steps: &[Step], first: bool) -> Result<()> {
        for step in steps {
            match step {
                Step::Op(op) => self.act(context, *op).await?,
                Step::Commit {
                    during,
                    twin,
                    guarded,
                    dropped,
                } => {
                    let guarded = *guarded && first;
                    self.commits(context, during, *twin, guarded, *dropped)
                        .await?;
                }
            }
        }
        Ok(())
    }

    /// Runs `op` through `context`, and applies it to the ledger. A timer
    /// call on a cancelled context writes at once, so the step skips it.
    async fn act(&self, context: &Held, op: Op) -> Result<()> {
        match op {
            Op::Send(id) => self.ledger.borrow_mut().send(context, self.model, id)?,
            Op::Timer(_) if context.should_cancel() => {}
            Op::Timer(call) => {
                let time = self.ledger.borrow_mut().timer(call);
                call.issue(context, time).await?;
            }
            Op::Read => {
                let read = context
                    .scheduled(TimerType::Application)
                    .await
                    .map_err(|error| eyre!("{error}"))?;
                let held = self.ledger.borrow().state();
                ensure!(read == held, "read {read:?}, held {held:?}");
            }
            Op::Use => {
                drop(context.batch(self.probe)?);
                self.ledger.borrow_mut().used = true;
            }
        }
        Ok(())
    }

    /// Runs a commit step through `context`. The `during` operations and the
    /// `twin` commit wait one yield, so they come while the first commit's
    /// flush runs. A `dropped` first commit makes no claim.
    async fn commits(
        &self,
        context: &Held,
        during: &[Op],
        twin: bool,
        guarded: bool,
        dropped: Option<u8>,
    ) -> Result<()> {
        let guard = guarded.then(|| context.batch(self.probe)).transpose()?;
        if guard.is_some() {
            self.ledger.borrow_mut().used = true;
            let second = context.batch(self.probe).map(drop);
            ensure!(
                second == Err(HoldError::Busy),
                "a second access gave {second:?}"
            );
        }
        let first = async {
            let commit = self.commit(context);
            let Some(yields) = dropped else {
                return Some(commit.await);
            };
            select! {
                biased;
                committed = commit => Some(committed),
                () = async { for _ in 0..yields { yield_now().await; } } => None,
            }
        };
        let ops = async {
            yield_now().await;
            for op in during {
                self.act(context, *op).await?;
            }
            Ok::<_, Report>(())
        };
        let second = async {
            yield_now().await;
            if twin {
                Some(self.commit(context).await)
            } else {
                None
            }
        };
        let (first, ops, second) = join3(first, ops, second).await;
        drop(guard);
        ops?;
        for committed in [first, second].into_iter().flatten() {
            self.ledger
                .borrow_mut()
                .observe(committed?, guarded, self.clean)?;
        }
        Ok(())
    }

    /// Runs a mid-handler commit. When it returns `Ok`, each tag expected
    /// before it must be confirmed, the store must hold the timers of a call
    /// since its start, and a used probe object must have flushed again.
    async fn commit(&self, context: &Held) -> Result<Result<(), StateAccessError>> {
        let (before, from, used) = {
            let ledger = self.ledger.borrow();
            (
                ledger.expected.clone(),
                ledger.states.len() - 1,
                ledger.used,
            )
        };
        let flushed = self.flushes();
        let committed = apply(context).await;
        if committed.is_ok() {
            let confirmed = self.model.confirmed();
            ensure!(
                before.iter().all(|tag| confirmed.contains(tag)),
                "a commit returned before {before:?} were confirmed: {confirmed:?}"
            );
            let stored = stored(self.outer);
            ensure!(
                self.ledger.borrow().states[from..].contains(&stored),
                "a commit returned with the timers {stored:?}"
            );
            ensure!(
                !used || self.flushes() > flushed,
                "a commit returned before the probe flushed"
            );
        }
        Ok(committed)
    }

    /// Checks the end of one attempt. Returns whether it succeeded.
    fn check<P, F: Display>(
        &self,
        result: Result<Flushed<(), P>, AttemptError<Report, (), F>>,
    ) -> Result<bool> {
        let ledger = self.ledger.borrow();
        for flush in self.model.flushes() {
            ensure!(
                flush.is_sorted(),
                "a flush enqueued out of order: {flush:?}"
            );
        }
        ensure!(!self.model.twice(), "the broker confirmed an id twice");
        let calls = self.log.calls(1);
        match result {
            Ok(_) => {
                if let Some(error) = ledger.failed {
                    bail!("an attempt succeeded after a failed commit: {error}");
                }
                let (confirmed, expected) = (self.model.confirmed(), &ledger.expected);
                ensure!(
                    expected.iter().all(|tag| confirmed.contains(tag)),
                    "confirmed {confirmed:?}, not {expected:?}"
                );
                let enqueued = self.model.flushes().concat();
                ensure!(
                    !self.clean || enqueued == *expected,
                    "enqueued {enqueued:?}"
                );
                let (stored, held) = (stored(self.outer), ledger.state());
                ensure!(stored == held, "stored {stored:?}, held {held:?}");
                let flushed = [Call::PreFlush, Call::Flush];
                ensure!(calls.ends_with(&flushed), "the probe ran {calls:?}");
                Ok(true)
            }
            Err(AttemptError::Phase { failure, .. }) => {
                ensure!(
                    !self.clean || ledger.failed.is_some(),
                    "a clean attempt failed: {failure}"
                );
                let aborted: &[Call] = if let Some(error) = ledger.failed {
                    let applied = failure.applied();
                    ensure!(
                        applied == error,
                        "the attempt failed with {applied}, not {error}"
                    );
                    &[Call::Abort, Call::Dropped]
                } else {
                    ensure!(matches!(failure, PhaseFailure::Effect { .. }), "{failure}");
                    &[Call::PreFlush, Call::Abort, Call::Dropped]
                };
                ensure!(calls.ends_with(aborted), "the probe ran {calls:?}");
                Ok(false)
            }
            Err(AttemptError::Handler(error)) => Err(error),
        }
    }

    /// The flushes of the probe object.
    fn flushes(&self) -> usize {
        self.log
            .calls(1)
            .iter()
            .filter(|call| **call == Call::Flush)
            .count()
    }
}

/// The application timers in the store of `outer`, sorted.
fn stored(outer: &Context) -> Vec<CompactDateTime> {
    let mut times = outer.durable_scheduled(TimerType::Application);
    times.sort_unstable();
    times
}

/// Sends a record with `tag` and an optional event id through `context`.
fn send<C>(context: &C, tag: u8, id: Option<u8>) -> Result<(), C::SendError>
where
    C: EventContext<Payload = Value>,
{
    let payload = match id {
        Some(id) => json!({ "tag": tag, "id": id }),
        None => json!({ "tag": tag }),
    };
    context.send(TOPIC.into(), KEY, payload)
}
