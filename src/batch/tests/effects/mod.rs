//! The held sends: the flushes of mid-handler commits and of the end of the
//! attempt, through the hold gate, against a model producer.

mod model;

use super::hold::STEPS;
use super::{Call, Context, Log, ProbeError, apply, attempt, attempt_with, context, subscribe};
use crate::batch::effects::Sends;
use crate::batch::signal::Clock;
use crate::batch::{AttemptError, HoldError, HoldSendError, Holding, Outbox, PhaseFailure};
use crate::consumer::event_context::EventContext;
use crate::consumer::middleware::tests::test_support::MockEventContext;
use crate::state::session::StageVote;
use crate::state::tests::support::UnavailableState;
use color_eyre::eyre::{Report, Result, bail, ensure};
use futures::future::{join, join3};
use model::{Answer, Model, record};
use parking_lot::Mutex;
use quickcheck::{Arbitrary, Gen, QuickCheck, TestResult};
use serde_json::{Value, json};
use std::cell::RefCell;
use std::collections::HashSet;
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;
use tokio::runtime::Builder;
use tokio::select;
use tokio::task::yield_now;
use tokio::time::{sleep, timeout};

/// The topic of every held record.
const TOPIC: &str = "effects";

/// The key of every held record.
const KEY: &str = "key";

/// The number of distinct event ids that the records use.
const IDS: u8 = 3;

/// The paused time after which the attempts of one script count as hung. A
/// commit that never gets its answer then fails the property at once.
const HANG: Duration = Duration::from_secs(3600);

/// The context that a leaf without a producer gives to the handler.
type Bare = Holding<Context, ()>;

/// The context that the leaf gives to the handler of the property.
type Held = Holding<Context, Model>;

/// The sends of one attempt: the next tag, the event ids that the attempt
/// held, and the tags that the broker must confirm.
#[derive(Default)]
struct Ledger {
    tag: u8,
    ids: HashSet<u8>,
    expected: Vec<u8>,
}

/// One step of a handler: a send with an optional event id, or a commit.
/// The `during` sends and a `twin` commit come while the commit's flush
/// runs. A `guarded` commit runs while a guard of the probe object is alive.
/// The handler drops a `dropped` commit two yields after it starts. Only a
/// commit with a `twin` drops, because the twin waits for the flush of the
/// dropped commit, and a later access before that end fails `Busy`.
#[derive(Clone, Debug)]
enum Step {
    Send(Option<u8>),
    Commit {
        during: Vec<Option<u8>>,
        twin: bool,
        guarded: bool,
        dropped: bool,
    },
}

/// The steps of each attempt, the producer's answers, its send timeout, and
/// the instant of the first attempt's cancel. Times are in milliseconds.
#[derive(Clone, Debug)]
struct Script {
    steps: Vec<Step>,
    answers: Vec<Answer>,
    timeout: Option<u8>,
    stop: Option<u8>,
}

impl Ledger {
    /// Sends the next tag with `id` through `context`. The record is expected
    /// when it has no id, or when its id is new in the attempt and the
    /// producer did not send it yet.
    fn send(&mut self, context: &Held, model: &Model, id: Option<u8>) -> Result<()> {
        if id.is_none_or(|id| !model.sent(id.into()) && self.ids.insert(id)) {
            self.expected.push(self.tag);
        }
        send(context, self.tag, id)?;
        self.tag += 1;
        Ok(())
    }
}
impl Arbitrary for Step {
    fn arbitrary(g: &mut Gen) -> Self {
        let id = |g: &mut Gen| bool::arbitrary(g).then(|| u8::arbitrary(g) % IDS);
        if u8::arbitrary(g) % 4 == 0 {
            let (during, twin) = (usize::arbitrary(g) % 3, bool::arbitrary(g));
            Self::Commit {
                during: (0..during).map(|_| id(g)).collect(),
                twin,
                guarded: u8::arbitrary(g) % 4 == 0,
                dropped: twin && bool::arbitrary(g),
            }
        } else {
            Self::Send(id(g))
        }
    }
}

impl Arbitrary for Script {
    fn arbitrary(g: &mut Gen) -> Self {
        let steps = usize::arbitrary(g) % 10;
        let (faults, answers) = (bool::arbitrary(g), usize::arbitrary(g) % 10);
        Self {
            steps: (0..steps).map(|_| Step::arbitrary(g)).collect(),
            answers: (0..answers)
                .map(|_| {
                    if faults {
                        Answer::arbitrary(g)
                    } else {
                        Answer::Delivers(u8::arbitrary(g) % 50)
                    }
                })
                .collect(),
            timeout: bool::arbitrary(g).then(|| u8::arbitrary(g)),
            stop: (u8::arbitrary(g) % 4 == 0).then(|| u8::arbitrary(g) % 50),
        }
    }

    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        let script = self.clone();
        let steps = self.steps.shrink().map({
            let script = script.clone();
            move |steps| Self {
                steps,
                ..script.clone()
            }
        });
        let answers = self.answers.shrink().map(move |answers| Self {
            answers,
            ..script.clone()
        });
        Box::new(steps.chain(answers))
    }
}

/// The held sends reach the broker through the hold gate, each record once.
///
/// Each attempt runs the script on one session. A commit flushes the records
/// so far, while `during` sends and a `twin` commit come. The handler can
/// drop the commit while its flush runs. The handler opens
/// the probe object at its end, so its flush waits for the flush of the
/// sends. The attempts repeat until one succeeds. Each attempt after the
/// first sends through the context of the attempt before it, which fails.
///
/// The checks:
/// - A commit that returns `Ok` finds each expected record before its call
///   confirmed.
/// - Each flush enqueues in call order, and no id is confirmed twice.
/// - A successful attempt confirmed each expected record of the attempt.
/// - A failed attempt failed the flush of the sends, and the probe object
///   aborted after its prepare.
/// - Without a fault or a stop, the first attempt and each unguarded commit
///   succeed, and the producer accepts exactly the expected records.
/// - The attempts end.
#[test]
fn prop_flushes_send_each_record_once() {
    fn prop(script: Script) -> TestResult {
        let runtime = Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build();
        let result = runtime.map_err(Into::into).and_then(|runtime| {
            runtime.block_on(async { timeout(HANG, flushes(script)).await })?
        });
        match result {
            Ok(()) => TestResult::passed(),
            Err(error) => TestResult::error(format!("{error:?}")),
        }
    }

    QuickCheck::new().quickcheck(prop as fn(Script) -> TestResult);
}

/// A delivery that is ready when the signal fires stays confirmed, so the
/// next flush does not send its record again. The signal fires while the
/// second record waits for queue room. The delivery of the first record then
/// wakes once, so the wait sees the signal before the delivery is ready.
#[tokio::test]
async fn a_ready_delivery_outlives_the_signal() -> Result<()> {
    let context: Context = MockEventContext::new().with_shutdown();
    for _ in 0..32_u8 {
        let model = Model::new(&[Answer::Delivers(0), Answer::Full], None);
        let mut sends = Sends::default();
        sends.push(record(TOPIC.into(), KEY, 0, None));
        sends.push(record(TOPIC.into(), KEY, 1, None));
        let clock = Clock::default();
        let stopped = {
            let flush = pin!(sends.flush(&model, clock.signal()));
            clock.watch(&context, Duration::ZERO, flush).await
        };
        ensure!(stopped.is_err(), "the flush did not stop");
        sends.flush(&model, Clock::default().signal()).await?;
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

/// A send through a context that outlived its attempt fails `Terminated` and
/// holds nothing. A hook and a leaked task see this context.
#[tokio::test]
async fn a_send_after_the_attempt_fails_terminated() -> Result<()> {
    let model = Model::default();
    let slot = Arc::new(Mutex::new(None));
    let leaked = Arc::clone(&slot);
    let result = attempt_with(
        &(),
        &model,
        context(StageVote::Ready),
        |context| async move {
            *leaked.lock() = Some(context);
            Ok::<_, ProbeError>(())
        },
    )
    .await;
    ensure!(result.is_ok(), "the attempt failed");
    let Some(context) = slot.lock().take() else {
        bail!("the handler kept no context");
    };
    ensure!(matches!(
        send(&context, 0, None),
        Err(HoldSendError::Hold(HoldError::Terminated))
    ));
    ensure!(
        model.flushes().is_empty(),
        "a late send reached the producer"
    );
    Ok(())
}

/// Runs the attempts of `script` against the model and checks the broker.
async fn flushes(script: Script) -> Result<()> {
    let clean = script.stop.is_none()
        && script
            .answers
            .iter()
            .all(|answer| matches!(answer, Answer::Delivers(_)));
    let timeout = script.timeout.map(|ms| Duration::from_millis(ms.into()));
    let model = Model::new(&script.answers, timeout);
    let log = Log::default();
    let ((_, probe, _), tables) = subscribe(STEPS, &log);
    let mut state = UnavailableState::new();
    let mut previous: Option<Held> = None;

    for attempt in 0..script.answers.len() + 2 {
        model.clear();
        log.clear();
        let context: Context = MockEventContext::new().with_session(state.clone());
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
        let (late, kept) = (previous.take(), &mut previous);
        let (ledger, model, probe) = (&RefCell::new(Ledger::default()), &model, &probe);
        let steps = &script.steps;
        let handler = |context: Held| async move {
            if let Some(late) = late {
                ensure!(matches!(
                    send(&late, 0, None),
                    Err(HoldSendError::Hold(HoldError::Terminated))
                ));
            }
            *kept = Some(context.clone());
            for step in steps {
                match step {
                    Step::Send(id) => ledger.borrow_mut().send(&context, model, *id)?,
                    Step::Commit {
                        during,
                        twin,
                        guarded,
                        dropped,
                    } => {
                        let guard = guarded.then(|| context.batch(probe)).transpose()?;
                        let committed =
                            commits(&context, model, ledger, during, *twin, *dropped).await?;
                        drop(guard);
                        ensure!(committed || !clean || *guarded, "a clean commit failed");
                    }
                }
            }
            drop(context.batch(probe)?);
            Ok(())
        };
        let (result, ()) = join(attempt_with(&tables, model, context, handler), cancel).await;

        let expected = ledger.take().expected;
        for flush in model.flushes() {
            ensure!(
                flush.is_sorted(),
                "a flush enqueued out of order: {flush:?}"
            );
        }
        ensure!(!model.twice(), "the broker confirmed an id twice");
        match result {
            Ok(_) => {
                let confirmed = model.confirmed();
                ensure!(
                    expected.iter().all(|tag| confirmed.contains(tag)),
                    "confirmed {confirmed:?}, not {expected:?}"
                );
                let enqueued = model.flushes().concat();
                ensure!(!clean || enqueued == expected, "enqueued {enqueued:?}");
                return Ok(());
            }
            Err(AttemptError::Phase { failure, .. }) => {
                ensure!(!clean, "a clean attempt failed: {failure}");
                ensure!(matches!(failure, PhaseFailure::Effect { .. }), "{failure}");
                let calls = log.calls(1);
                let aborted = [Call::PreFlush, Call::Abort, Call::Dropped];
                ensure!(calls.ends_with(&aborted), "the probe ran {calls:?}");
            }
            Err(AttemptError::Handler(error)) => return Err(error),
        }
        state = state.next_attempt();
    }
    bail!("no attempt succeeded")
}

/// Runs a commit step through `context`. The `during` sends and the `twin`
/// commit wait one yield, so they come while the first commit's flush runs.
/// A `dropped` first commit ends after two yields, and then makes no claim.
/// Returns whether each commit succeeded.
async fn commits(
    context: &Held,
    model: &Model,
    ledger: &RefCell<Ledger>,
    during: &[Option<u8>],
    twin: bool,
    dropped: bool,
) -> Result<bool> {
    let first = async {
        let commit = commit(context, model, ledger.borrow().expected.clone());
        if !dropped {
            return commit.await;
        }
        select! {
            biased;
            committed = commit => committed,
            () = async { yield_now().await; yield_now().await } => Ok(true),
        }
    };
    let sends = async {
        yield_now().await;
        for id in during {
            ledger.borrow_mut().send(context, model, *id)?;
        }
        Ok::<_, Report>(())
    };
    let second = async {
        yield_now().await;
        let before = ledger.borrow().expected.clone();
        if twin {
            commit(context, model, before).await
        } else {
            Ok(true)
        }
    };
    let (first, sends, second) = join3(first, sends, second).await;
    sends?;
    Ok(first? && second?)
}

/// Runs a mid-handler commit. When it returns `Ok`, each tag of `before`
/// must be confirmed. Returns whether the commit succeeded.
async fn commit(context: &Held, model: &Model, before: Vec<u8>) -> Result<bool> {
    let committed = apply(context).await.is_ok();
    let confirmed = model.confirmed();
    ensure!(
        !committed || before.iter().all(|tag| confirmed.contains(tag)),
        "a commit returned before {before:?} were confirmed: {confirmed:?}"
    );
    Ok(committed)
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
