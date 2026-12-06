//! Tests of batch objects at one key and one attempt: the phases against a
//! one-attempt model, the lifecycle of each object, the hold gate, the cancel
//! signal of the phases, the row pool, the held sends and timer calls, the
//! producer outbox, and the batch of a language client.

mod effects;
mod foreign;
mod hold;
mod lanes;
mod phases;
mod producer;
mod runs;
mod signal;
mod timers;

use super::{
    AsyncFactory, AsyncHandle, AttemptError, Batch, BatchConfigurationError, Definition, Factory,
    Flushed, Handle, Holding, Layout, Merge, Now, Opens, Signal, batch, batch_async, register, run,
};
use crate::consumer::event_context::{EventContext, StateAccessError};
use crate::consumer::middleware::tests::test_support::MockEventContext;
use crate::error::{ClassifyError, ErrorCategory};
use crate::state::descriptor::Registered;
use crate::state::session::sealed::StateLifecycle;
use crate::state::session::{LifecycleAccess, StageVote};
use crate::state::tests::support::UnavailableState;
use crate::test_util::CapturedEvents;
use color_eyre::eyre::{Report, bail, ensure};
use parking_lot::Mutex;
use quickcheck::{Arbitrary, Gen, TestResult};
use serde_json::Value;
use std::future::ready;
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;
use tokio::runtime::Builder;
use tokio::select;
use tokio::sync::Notify;
use tokio::task::yield_now;
use tokio::time::timeout;

/// The number of definitions in a probe subscription.
const OBJECTS: usize = 3;

/// The paused time after which a test counts as hung. On a paused runtime,
/// time jumps to the next timer when each task is idle. So a lost wake fails
/// the test at once.
const HANG: Duration = Duration::from_secs(3600);

/// The warning of a failed `abort` or `post_flush`. Each probe object ends
/// without error, so this warning marks a call that Prosody must not make: a
/// second end of one object, or the end of an absent method.
const FAILED_END: &str = "failed in its last call";

/// An object without a prepare.
const PLAIN: Steps = Steps {
    prepares: false,
    prepare: None,
    flush: None,
    late: false,
    full: false,
};

/// An object without a prepare, and an object with one.
const STEPS: [Steps; OBJECTS] = [
    PLAIN,
    Steps {
        prepares: true,
        ..PLAIN
    },
    PLAIN,
];

/// The categories that a scripted failure can have.
const CATEGORIES: [ErrorCategory; 3] = [
    ErrorCategory::Transient,
    ErrorCategory::Permanent,
    ErrorCategory::Terminal,
];

/// A scripted failure, with its category.
#[derive(Debug, Error)]
#[error("probe step failed ({0:?})")]
struct ProbeError(ErrorCategory);

/// One call that Prosody made on a probe object, or the object's end.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Call {
    Made,
    PreFlush,
    Flush,
    Abort,
    PostFlush,
    Dropped,
}

/// The calls on every probe object, in order. The definition's index names
/// the object.
#[derive(Clone, Default)]
struct Log {
    calls: Arc<Mutex<Vec<(usize, Call)>>>,
    /// Wakes each wait for a call.
    pushed: Arc<Notify>,
}

/// The scripted results of one object's steps. `None` is success.
#[derive(Clone, Copy, Debug)]
struct Steps {
    /// Whether the object has a prepare.
    prepares: bool,
    prepare: Option<ErrorCategory>,
    flush: Option<ErrorCategory>,
    /// Whether each step returns only after the cancel signal fired.
    late: bool,
    /// The answer of `should_flush`.
    full: bool,
}

/// A batch object that logs each call and returns its scripted results.
/// Each step yields once, so the steps of different objects interleave.
struct Probe {
    id: usize,
    steps: Steps,
    log: Log,
}

/// A context whose session seals with a scripted vote.
type Context = MockEventContext<Value, UnavailableState<Value>>;

/// The definitions of a probe subscription. The last one opens its object.
type Definitions = (Def, Def, Definition<Opens<Open>>);

/// One probe definition whose factory makes its object at once.
type Def = Definition<Now<Make>>;

/// The tables of a probe subscription.
type Tables = <Definitions as super::set::Register>::Tables;

/// The factory of one probe definition.
#[derive(Clone)]
struct Make {
    id: usize,
    steps: Steps,
    log: Log,
}

/// The factory of a probe definition that opens its object.
#[derive(Clone)]
struct Open(Make);

/// The handles of a probe subscription.
type Handles = (Handle<Make>, Handle<Make>, AsyncHandle<Open>);

impl ClassifyError for ProbeError {
    fn classify_error(&self) -> ErrorCategory {
        self.0
    }
}

impl Log {
    fn push(&self, id: usize, call: Call) {
        self.calls.lock().push((id, call));
        self.pushed.notify_waiters();
    }

    /// Completes when the object of definition `id` got `call`.
    async fn called(&self, id: usize, call: Call) {
        loop {
            let mut pushed = pin!(self.pushed.notified());
            pushed.as_mut().enable();
            if self.calls(id).contains(&call) {
                return;
            }
            pushed.await;
        }
    }

    /// The calls on the object of definition `id`.
    fn calls(&self, id: usize) -> Vec<Call> {
        self.calls
            .lock()
            .iter()
            .filter(|(object, _)| *object == id)
            .map(|(_, call)| *call)
            .collect()
    }

    /// Every call with its object, in order.
    fn entries(&self) -> Vec<(usize, Call)> {
        self.calls.lock().clone()
    }

    /// The number of logged calls of `call`.
    fn count(&self, call: Call) -> usize {
        self.calls
            .lock()
            .iter()
            .filter(|(_, made)| *made == call)
            .count()
    }

    fn clear(&self) {
        self.calls.lock().clear();
    }
}

impl Make {
    /// The factory of definition `id`, whose objects log to `log`.
    fn new(id: usize, steps: Steps, log: &Log) -> Self {
        Self {
            id,
            steps,
            log: log.clone(),
        }
    }
}

impl Batch for Probe {
    type Error = ProbeError;

    fn should_flush(&self) -> bool {
        self.steps.full
    }

    async fn flush(&mut self, signal: Signal<'_>) -> Result<(), ProbeError> {
        self.log.push(self.id, Call::Flush);
        step(self.steps.late.then_some(signal), self.steps.flush).await
    }

    fn pre_flush(
        &mut self,
        signal: Signal<'_>,
    ) -> Option<impl Future<Output = Result<(), ProbeError>> + Send> {
        self.steps.prepares.then(|| {
            self.log.push(self.id, Call::PreFlush);
            step(self.steps.late.then_some(signal), self.steps.prepare)
        })
    }

    fn post_flush(self) -> impl Future<Output = Result<(), ProbeError>> + Send {
        self.log.push(self.id, Call::PostFlush);
        ready(Ok(()))
    }

    fn abort(self) -> impl Future<Output = Result<(), ProbeError>> + Send {
        self.log.push(self.id, Call::Abort);
        ready(Ok(()))
    }
}

impl Merge for Probe {
    /// The phase tests form no lane, so no merge runs. A fake client object
    /// over a probe needs the bound.
    fn merge(&mut self, _other: &Self) {}
}

impl Drop for Probe {
    fn drop(&mut self) {
        self.log.push(self.id, Call::Dropped);
    }
}

impl Factory for Make {
    type Batch = Probe;

    fn make(&self) -> Probe {
        self.log.push(self.id, Call::Made);
        Probe {
            id: self.id,
            steps: self.steps,
            log: self.log.clone(),
        }
    }
}

impl AsyncFactory for Open {
    type Batch = Probe;

    fn open(&self) -> impl Future<Output = Result<Probe, ProbeError>> + Send {
        ready(Ok(self.0.make()))
    }
}

impl Arbitrary for Steps {
    fn arbitrary(g: &mut Gen) -> Self {
        Self {
            prepares: bool::arbitrary(g),
            prepare: outcome(g),
            flush: outcome(g),
            late: false,
            full: bool::arbitrary(g),
        }
    }
}

/// Registers one probe subscription with one row.
fn subscribe(
    steps: [Steps; OBJECTS],
    log: &Log,
) -> Result<(Handles, Tables), BatchConfigurationError> {
    let [a, b, c] = steps;
    let definitions = (
        batch(Make::new(0, a, log)),
        batch(Make::new(1, b, log)),
        batch_async(Open(Make::new(2, c, log))),
    );
    let (handles, tables, _lanes) = register(definitions, Layout::alone(1))?;
    Ok((handles, tables))
}

/// Runs one attempt of `call` with `tables`, no producer, and no phase floor.
async fn attempt<T, C, Out, E, F, K>(
    tables: &T,
    context: C,
    call: K,
) -> Result<Flushed<Out, T::Objects>, AttemptError<E, Out, T::Error>>
where
    T: super::Tables,
    C: EventContext,
    F: Future<Output = Result<Out, E>>,
    K: FnOnce(Holding<C, ()>) -> F,
{
    run(tables, &(), Duration::ZERO, false, context, call).await
}

/// The handler's output of an attempt that succeeded.
fn output<O, P, E, F>(
    result: Result<Flushed<O, P>, AttemptError<E, O, F>>,
) -> color_eyre::Result<O> {
    let Ok(flushed) = result else {
        bail!("the attempt failed");
    };
    Ok(flushed.into_parts().0)
}

/// Runs `work` on a paused runtime, and fails when it hangs. It boxes
/// `work`, because the futures of the tests are large.
fn guarded<F: Future>(work: F) -> impl Future<Output = color_eyre::Result<F::Output>> {
    let work = Box::pin(work);
    async move { Ok(timeout(HANG, work).await?) }
}

/// Runs `work` as one case of a property, on a fresh runtime with paused
/// time, under the hang guard.
fn paused(work: impl Future<Output = color_eyre::Result<()>>) -> TestResult {
    let ran = Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .map_err(Report::from)
        .and_then(|runtime| runtime.block_on(guarded(work))?);
    ran.map_or_else(
        |error| TestResult::error(format!("{error:?}")),
        |()| TestResult::passed(),
    )
}

/// The flush step of a mid-handler commit, under the session gate.
async fn commit<C>(context: &C) -> Result<(), StateAccessError>
where
    C: EventContext<State = UnavailableState<Value>>,
{
    let session = context.state(Registered::new(LifecycleAccess))?;
    let permit = session.gate().read().await;
    session.holds().commit(&permit).await
}

/// A context whose seals vote `vote`.
fn context(vote: StageVote) -> Context {
    MockEventContext::new().with_session(UnavailableState::new().with_vote(vote))
}

/// A scripted result: success most of the time, else a failure of any
/// category.
fn outcome(g: &mut Gen) -> Option<ErrorCategory> {
    (u8::arbitrary(g) % 3 == 0).then(|| *g.choose(&CATEGORIES).unwrap_or(&CATEGORIES[0]))
}

/// A stage vote: `Ready` most of the time.
fn vote(g: &mut Gen) -> StageVote {
    *g.choose(&[
        StageVote::Ready,
        StageVote::Ready,
        StageVote::Rejected,
        StageVote::Abandoned,
    ])
    .unwrap_or(&StageVote::Ready)
}

/// Runs the detached aborts until each made object dropped. The bound is a
/// hang guard, and the oracles are the assertions.
async fn drain(log: &Log) {
    for _ in 0..64_u8 {
        if log.count(Call::Made) == log.count(Call::Dropped) {
            return;
        }
        yield_now().await;
    }
}

/// Runs `work` to its end, or drops it after `yields` yields of the caller.
/// Each yield first polls `work` again. Gives `None` when `work` dropped.
async fn within<F: Future>(work: F, yields: Option<u8>) -> Option<F::Output> {
    let Some(yields) = yields else {
        return Some(work.await);
    };
    select! {
        biased;
        output = work => Some(output),
        () = async { for _ in 0..yields { yield_now().await; } } => None,
    }
}

/// Fails when `events` holds a [`FAILED_END`] warning.
fn no_failed_end(events: &CapturedEvents) -> color_eyre::Result<()> {
    let count = events.count(FAILED_END);
    ensure!(count == 0, "{count} calls of abort or post_flush failed");
    Ok(())
}

/// Yields once, waits for the signal of a late step, then returns the
/// scripted result.
async fn step(late: Option<Signal<'_>>, result: Option<ErrorCategory>) -> Result<(), ProbeError> {
    yield_now().await;
    if let Some(signal) = late {
        signal.on_cancel().await;
    }
    result.map_or(Ok(()), |category| Err(ProbeError(category)))
}
