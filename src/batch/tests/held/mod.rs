//! Tests of commits and the end of an attempt. Each flushes held work through
//! the attempt gate. The work is sends against a model producer, timer calls
//! against the mock timer store, and a probe object.

mod model;
mod script;

use super::{
    Call, Context, Log, Make, ProbeError, SCRIPTS, attempt, commit, context, output, paused,
    subscribe, within,
};
use crate::batch::attempt as batch_attempt;
use crate::batch::held::Sends;
use crate::batch::signal::Canceller;
use crate::batch::{
    AttemptError, BatchAccessError, Flushed, Handle, HoldingContext, PhaseFailure, SendError,
};
use crate::consumer::event_context::EventContext;
use crate::consumer::middleware::tests::test_support::MockEventContext;
use crate::error::ClassifyError;
use crate::state::access::StateAccessError;
use crate::state::session::StageStatus;
use crate::state::tests::support::UnavailableState;
use crate::timers::TimerType;
use crate::timers::datetime::CompactDateTime;
use color_eyre::eyre::{Report, Result, bail, ensure, eyre};
use futures::future::{OptionFuture, join3};
use futures::poll;
use model::{Answer, Model, ModelError, record};
use quickcheck::{QuickCheck, TestResult};
use script::{Commit, Ledger, Op, Script, Step};
use serde_json::{Value, json};
use std::cell::RefCell;
use std::fmt::Display;
use std::mem::replace;
use std::pin::pin;
use std::task::Poll;
use std::time::Duration;
use tokio::task::yield_now;

/// The topic of every held record.
const TOPIC: &str = "effects";

/// The key of every held record.
const KEY: &str = "key";

/// The context that the leaf gives to the handler of the property.
type Held = HoldingContext<Context, Model>;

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

/// Commits and the end of the attempt flush each held record, timer call, and
/// answer once, and the first failed commit fails the attempt.
///
/// The attempts run the script on one session until one attempt succeeds. A
/// commit flushes the work so far. The `during` operations run while that flush
/// runs. The `twin` commit runs then too. The handler can drop a commit during
/// its flush, and can end with a commit that it does not await. Timer writes
/// can fail.
///
/// The checks:
/// - When a commit returns `Ok`, the broker has confirmed each earlier record,
///   and each earlier answer went out. The store then holds the timers of each
///   call since the commit started. If the attempt used the probe object since
///   the commit before, a probe object flushed.
/// - A read gives the held timers.
/// - Each flush enqueues in call order, no id is confirmed twice, and no answer
///   goes out twice.
/// - After a failed commit, each later commit and the attempt fail with its
///   error, and the current probe object aborts.
/// - A successful attempt confirms each expected record, and it delivers each
///   held answer. Its store holds the held timers. The current probe object
///   flushes at its end.
/// - An attempt that fails at its end names the send or the timer flush. It
///   aborts the current probe object after its pre-flush, without a flush.
/// - Each probe object flushes at most once, and an object whose flush returned
///   `Ok` never aborts. In a successful attempt, each probe object flushes
///   exactly once.
/// - After the call and in the next attempt, a send, a commit, and an access
///   through the attempt's context fail `Terminated`. In the next attempt, an
///   access through the middleware context of the earlier attempt fails too.
/// - Without a fault, each commit and the first attempt succeed, and the
///   producer accepts exactly the expected records.
/// - No attempt hangs.
#[test]
fn prop_commits_follow_the_model() {
    QuickCheck::new().quickcheck((|script| paused(run_script(script))) as fn(Script) -> TestResult);
}

/// A delivery that is ready when the signal fires completes. Its record then
/// enters the duplicate cache, and the next flush skips it.
///
/// The signal fires while the second record waits for queue room. The delivery
/// of the first record then wakes once. The wait sees the signal before the
/// delivery is ready.
#[tokio::test]
async fn a_ready_delivery_outlives_the_signal() -> Result<()> {
    let context: Context = MockEventContext::new().with_shutdown();
    let sends = || {
        let mut sends = Sends::default();
        sends.push(record(TOPIC.into(), KEY, 0, Some(0)));
        sends.push(record(TOPIC.into(), KEY, 1, Some(1)));
        sends
    };
    let model = Model::new(&[Answer::Delivers(0), Answer::Full], None);
    let clock = Canceller::default();
    let stopped = {
        let flush = pin!(sends().flush(&model, clock.signal()));
        clock.watch(&context, Duration::ZERO, flush).await
    };
    ensure!(stopped.is_err(), "the flush did not stop");
    sends().flush(&model, Canceller::default().signal()).await?;
    let flushes = model.flushes();
    ensure!(flushes == [[0], [1]], "the flushes sent {flushes:?}");
    Ok(())
}

/// A delivery that is not ready when the signal fires has an unknown result,
/// so the flush fails `Stopped`.
#[tokio::test(start_paused = true)]
async fn an_unready_delivery_fails_the_flush() -> Result<()> {
    let context: Context = MockEventContext::new().with_shutdown();
    let mut sends = Sends::default();
    sends.push(record(TOPIC.into(), KEY, 0, Some(0)));
    let model = Model::new(&[Answer::Delivers(1)], None);
    let clock = Canceller::default();
    let flush = pin!(sends.flush(&model, clock.signal()));
    let stopped = clock.watch(&context, Duration::ZERO, flush).await;
    ensure!(
        stopped == Err(ModelError::Stopped),
        "the flush gave {stopped:?}"
    );
    ensure!(
        model.confirmed().is_empty(),
        "the broker confirmed the record"
    );
    Ok(())
}

/// A failed flush returns its most severe failure, and the earliest one of
/// equal severity. A failed enqueue ends the enqueues, and it comes before
/// each failed delivery.
#[test]
fn prop_flush_returns_the_worst_failure() {
    QuickCheck::new()
        .quickcheck((|answers| paused(worst_failure(answers))) as fn(Vec<Answer>) -> TestResult);
}

/// Flushes one record for each of `answers`. A full queue fails immediately.
async fn worst_failure(answers: Vec<Answer>) -> Result<()> {
    let mut sends = Sends::default();
    for tag in 0..answers.len() {
        sends.push(record(TOPIC.into(), KEY, u8::try_from(tag)?, None));
    }
    let model = Model::new(&answers, Some(Duration::ZERO));
    let flushed = sends.flush(&model, Canceller::default().signal()).await;

    let stop = answers
        .iter()
        .position(|answer| matches!(answer, Answer::Full | Answer::Failed));
    let enqueue = stop.map(|at| match answers[at] {
        Answer::Full => ModelError::Full,
        _ => ModelError::Failed,
    });
    let lost = answers[..stop.unwrap_or(answers.len())]
        .iter()
        .filter(|answer| matches!(answer, Answer::Fails(_)))
        .map(|_| ModelError::Lost);
    // `max_by_key` keeps the last maximum, so the reverse order keeps the
    // earliest one.
    let expected = (enqueue.into_iter().chain(lost))
        .rev()
        .max_by_key(|error| error.classify_error().severity());
    ensure!(
        flushed.as_ref().err() == expected.as_ref(),
        "{answers:?} gave {flushed:?}, expected {expected:?}"
    );
    Ok(())
}

/// A leaf without a producer refuses each send and excise.
#[tokio::test]
async fn sends_without_a_producer_fail_unregistered() -> Result<()> {
    let result = attempt(&(), context(StageStatus::Ready), |context| async move {
        let sent = context.send(TOPIC.into(), KEY, json!({ "tag": 0_u8 }));
        let excised = context.excise(TOPIC.into(), KEY);
        Ok::<_, ProbeError>((sent, excised))
    })
    .await;
    let (sent, excised) = output(result)?;
    ensure!(sent == Err(BatchAccessError::Unregistered));
    ensure!(excised == Err(BatchAccessError::Unregistered));
    Ok(())
}

/// Runs the attempts of `script` against the model and checks the broker,
/// the timer store, and the probe object.
async fn run_script(script: Script) -> Result<()> {
    let clean = script.faults == 0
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
    let ((_, probe, _), tables) = subscribe(SCRIPTS, &log)?;
    let mut state = UnavailableState::new();
    let mut previous: Option<Held> = None;
    let mut earlier: Option<Context> = None;

    for attempt in 0..script.answers.len() + usize::from(script.faults) + 2 {
        model.clear();
        log.clear();
        let context = outer.clone().with_session(state.clone());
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
        let (mut tail, mut waits) = (pin!(commit(&outside)), script.tail.is_some());
        let (late, kept) = (previous.take(), &mut previous);
        let former = earlier.replace(context.clone());
        let (pending, waiting) = (&mut tail, &mut waits);
        let (harness, script) = (&harness, &script);
        let handler = |context: Held| async move {
            if let Some(late) = late {
                harness.late(&late).await?;
            }
            if let Some(former) = former {
                let access = former.batch(harness.probe, |_| ());
                ensure!(
                    access == Err(BatchAccessError::Terminated),
                    "a middleware handle of the earlier attempt gave {access:?}"
                );
            }
            *kept = Some(context.clone());
            harness.steps(&context, &script.steps).await?;
            context.batch(harness.probe, |_| ())?;
            // After a failed commit, the commit that starts as the handler
            // returns fails immediately.
            if let Some(served) = script.tail {
                if let Poll::Ready(answer) = poll!(pending.as_mut()) {
                    *waiting = false;
                    harness.ledger.borrow_mut().observe(answer, clean)?;
                } else if served {
                    yield_now().await;
                }
            }
            Ok(())
        };
        let result = batch_attempt(&tables, &model, Duration::ZERO, false, context, handler).await;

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
        state = state.next_attempt().await;
    }
    bail!("no attempt succeeded")
}

impl Harness<'_> {
    /// Checks a context whose handler call has ended. A hook and a leaked
    /// task see it. Its send, commit, and access fail `Terminated`, so they
    /// hold and flush nothing.
    async fn late(&self, late: &Held) -> Result<()> {
        let sent = send(late, 0, None);
        ensure!(matches!(
            sent,
            Err(SendError::Access(BatchAccessError::Terminated))
        ));
        let answer = commit(late).await;
        ensure!(
            matches!(answer, Err(StateAccessError::Terminated)),
            "a late commit gave {answer:?}"
        );
        ensure!(late.batch(self.probe, |_| ()) == Err(BatchAccessError::Terminated));
        Ok(())
    }

    /// Runs `steps` through `context`.
    async fn steps(&self, context: &Held, steps: &[Step]) -> Result<()> {
        for step in steps {
            match step {
                Step::Op(op) => self.act(context, *op).await?,
                Step::Commit(step) => self.commits(context, step).await?,
            }
        }
        Ok(())
    }

    /// Runs `op` through `context`, and applies it to the ledger.
    async fn act(&self, context: &Held, op: Op) -> Result<()> {
        match op {
            Op::Send(id) => self.ledger.borrow_mut().send(context, self.model, id)?,
            Op::Excise => self.ledger.borrow_mut().excise(context)?,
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
                context.batch(self.probe, |_| ())?;
                self.ledger.borrow_mut().used = true;
            }
            Op::Answer => self.ledger.borrow_mut().answer(context)?,
        }
        Ok(())
    }

    /// Runs a commit `step` through `context`. The `during` operations and the
    /// `twin` commit wait one yield, so they run while the flush of the first
    /// commit runs. A `dropped` first commit has no result to check.
    async fn commits(&self, context: &Held, step: &Commit) -> Result<()> {
        let first = within(self.commit(context), step.dropped);
        let ops = async {
            yield_now().await;
            for op in &step.during {
                self.act(context, *op).await?;
            }
            Ok::<_, Report>(())
        };
        let second = async {
            yield_now().await;
            OptionFuture::from(step.twin.then(|| self.commit(context))).await
        };
        let (first, ops, second) = join3(first, ops, second).await;
        ops?;
        for committed in [first, second].into_iter().flatten() {
            self.ledger.borrow_mut().observe(committed?, self.clean)?;
        }
        Ok(())
    }

    /// Runs a commit. When it returns `Ok`, four facts hold. The broker has
    /// confirmed each tag expected before it. Each answer held before it went
    /// out. The store holds the timers of each call since the start. When a
    /// use of the probe object came after the start of the commit before, a
    /// probe object flushed.
    async fn commit(&self, context: &Held) -> Result<Result<(), StateAccessError>> {
        let (before, answers, from, used) = {
            let mut ledger = self.ledger.borrow_mut();
            let used = replace(&mut ledger.used, false);
            let answers = ledger.answers.clone();
            (
                ledger.expected.clone(),
                answers,
                ledger.states.len() - 1,
                used,
            )
        };
        let flushed = self.log.count(Call::Flush);
        let committed = commit(context).await;
        if committed.is_ok() {
            let confirmed = self.model.confirmed();
            ensure!(
                before.iter().all(|tag| confirmed.contains(tag)),
                "a commit returned before {before:?} were confirmed: {confirmed:?}"
            );
            let answered = self.model.answered();
            ensure!(
                answers.iter().all(|tag| answered.contains(tag)),
                "a commit returned before the answers {answers:?} went out: {answered:?}"
            );
            let stored = stored(self.outer);
            ensure!(
                self.ledger.borrow().states[from..].contains(&stored),
                "a commit returned with the timers {stored:?}"
            );
            ensure!(
                !used || self.log.count(Call::Flush) > flushed,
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
        let mut answered = self.model.answered();
        answered.sort_unstable();
        ensure!(
            answered.windows(2).all(|pair| pair[0] != pair[1]),
            "an answer went out twice: {answered:?}"
        );
        // The latest object is the current one at the end. The commits
        // retired each earlier one.
        let calls = self.log.latest(1);
        let once = self.log.flushes_once(1, result.is_ok());
        ensure!(once.is_ok(), "{once:?}");
        match result {
            Ok(_) => {
                if let Some(error) = &ledger.failed {
                    bail!("an attempt succeeded after a failed commit: {error}");
                }
                let (confirmed, expected) = (self.model.confirmed(), &ledger.expected);
                ensure!(
                    expected.iter().all(|tag| confirmed.contains(tag)),
                    "confirmed {confirmed:?}, not {expected:?}"
                );
                ensure!(
                    answered == ledger.answers,
                    "answered {answered:?}, held {:?}",
                    ledger.answers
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
                let aborted: &[Call] = if let Some(error) = &ledger.failed {
                    let applied = failure.applied();
                    ensure!(
                        applied == *error,
                        "the attempt failed with {applied}, not {error}"
                    );
                    &[Call::Abort, Call::Dropped]
                } else {
                    let effect = matches!(
                        failure,
                        PhaseFailure::HeldWork {
                            batch: "prosody::send" | "prosody::timer",
                            ..
                        }
                    );
                    ensure!(effect, "{failure}");
                    &[Call::PreFlush, Call::Abort, Call::Dropped]
                };
                ensure!(calls.ends_with(aborted), "the probe ran {calls:?}");
                Ok(false)
            }
            Err(AttemptError::Handler(error)) => Err(error),
        }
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
    context.send(TOPIC.into(), KEY, payload(tag, id))
}

/// The payload of the record with `tag` and an optional event id.
fn payload(tag: u8, id: Option<u8>) -> Value {
    match id {
        Some(id) => json!({ "tag": tag, "id": id }),
        None => json!({ "tag": tag }),
    }
}
