//! Tests of batch objects at one key and one attempt. The submodules cover the
//! phases, the lifecycle of each object, and the attempt gate. They also cover
//! the row pool and the held sends and timer calls. The last submodules cover
//! the identities of held records across replays, the producer outbox, the
//! canceller of the phases, and the batch of a language client.

mod access;
mod erased;
mod gate;
pub(crate) mod held;
mod identity;
mod merge;
mod phases;
mod pool;
pub(crate) mod probe;
mod producer;
mod runs;
pub(crate) mod signal;
mod subject;
mod timers;

use super::{
    AsyncHandle, AttemptError, BatchConfigurationError, BatchSettings, Definition, Flushed,
    FromAsyncFactory, FromFactory, Handle, HoldingContext, batch, batch_async, register,
};
use crate::consumer::event_context::{EventContext, StateAccessError};
use crate::consumer::middleware::tests::test_support::MockEventContext;
use crate::state::descriptor::Registered;
use crate::state::session::sealed::StateLifecycle;
use crate::state::session::{LifecycleAccess, StageStatus};
use crate::state::tests::support::UnavailableState;
use crate::test_util::CapturedEvents;
use color_eyre::eyre::{bail, ensure};
use probe::{Call, Fault, Log, Make, Open, PLAIN, Probe, ProbeError, Script, limited};
use quickcheck::{Gen, TestResult};
use serde_json::Value;
use std::time::Duration;
use tokio::runtime::Builder;
use tokio::select;
use tokio::task::yield_now;
use tokio::time::timeout;
use uuid::Uuid;

/// The number of definitions in a probe subscription.
const OBJECTS: usize = 3;

/// The paused time after which a test counts as hung. On a paused runtime,
/// time jumps to the next timer when each task is idle. A task that never
/// wakes then fails the test immediately.
const HANG: Duration = Duration::from_secs(3600);

/// The warning of a failed `abort` or `post_flush`. Each probe object ends
/// without error. This warning therefore marks a call that Prosody must not
/// make. One case is a second `abort` or `post_flush` of one object. Another
/// is a call to an object without that method.
const FAILED_END: &str = "failed when Prosody ended it";

/// The scripts of the three probe objects. Only the second object has a
/// pre-flush.
const SCRIPTS: [Script; OBJECTS] = [
    PLAIN,
    Script {
        pre_flushes: true,
        ..PLAIN
    },
    PLAIN,
];

/// A context whose session returns a scripted stage result.
type Context = MockEventContext<Value, UnavailableState<Value>>;

/// The definitions of a probe subscription. The last one opens its object.
type Definitions = (Def, Def, Definition<FromAsyncFactory<Open>>);

/// One probe definition whose factory makes its object without waiting.
type Def = Definition<FromFactory<Make>>;

/// The tables of a probe subscription.
type Tables = <Definitions as super::set::Register>::Tables;

/// The handles of a probe subscription.
type Handles = (Handle<Make>, Handle<Make>, AsyncHandle<Open>);

/// Registers one probe subscription with one row, with the limit of each
/// script.
fn subscribe(
    scripts: [Script; OBJECTS],
    log: &Log,
) -> Result<(Handles, Tables), BatchConfigurationError> {
    let [a, b, c] = scripts;
    let definitions = (
        limited(a, batch(Make::new(0, a, log))),
        limited(b, batch(Make::new(1, b, log))),
        limited(c, batch_async(Open(Make::new(2, c, log)))),
    );
    let (handles, tables, _mergers) = register(definitions, BatchSettings::without_groups(1))?;
    Ok((handles, tables))
}

/// Runs one attempt of `call` with `tables`, no producer, and a zero phase
/// floor.
async fn attempt<T, C, Out, E, F, K>(
    tables: &T,
    context: C,
    call: K,
) -> Result<Flushed<Out, T::Objects>, AttemptError<E, Out, T::Error>>
where
    T: super::Tables,
    C: EventContext,
    F: Future<Output = Result<Out, E>>,
    K: FnOnce(HoldingContext<C, ()>) -> F,
{
    super::attempt(tables, &(), Duration::ZERO, context, call).await
}

/// Runs `work` as the phases of the attempt of `context` run: after its
/// handler call returns.
///
/// # Errors
///
/// When `context` has no session.
pub(crate) async fn in_phases<C: EventContext, F: Future>(
    context: &C,
    work: F,
) -> color_eyre::Result<F::Output> {
    let Ok(session) = context.state(Registered::new(LifecycleAccess)) else {
        bail!("the context has no session");
    };
    let gate = session.attempt_view().gate();
    drop(gate.start_call(&(), Uuid::nil()).await);
    drop(gate.take_attempt());
    Ok(work.await)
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

/// Runs `work` as one case of a property. See [`on_paused`].
fn paused(work: impl Future<Output = color_eyre::Result<()>>) -> TestResult {
    verdict(on_paused(work))
}

/// Runs `work` on a fresh runtime with paused time, under the hang guard,
/// and returns its output. Each runtime starts its clock and its random
/// order of `select!` branches again.
fn on_paused<T>(work: impl Future<Output = color_eyre::Result<T>>) -> color_eyre::Result<T> {
    let runtime = Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()?;
    runtime.block_on(guarded(work))?
}

/// The result of a property case that `checked` gives.
fn verdict(checked: color_eyre::Result<()>) -> TestResult {
    checked.map_or_else(
        |error| TestResult::error(format!("{error:?}")),
        |()| TestResult::passed(),
    )
}

/// The flush step of a commit: the access locks, then the session gate.
async fn commit<C>(context: &C) -> Result<(), StateAccessError>
where
    C: EventContext<State = UnavailableState<Value>>,
{
    let session = context.state(Registered::new(LifecycleAccess))?;
    let access = session.attempt_view().lock_accesses().await;
    let permit = session.gate().lock().await;
    session
        .attempt_view()
        .flush(access, &permit)
        .await
        .map(drop)
}

/// A context whose stage returns `status`.
fn context(status: StageStatus) -> Context {
    MockEventContext::new().with_session(UnavailableState::new().with_status(status))
}

/// A random stage result: `Ready` most of the time.
fn status(g: &mut Gen) -> StageStatus {
    *g.choose(&[
        StageStatus::Ready,
        StageStatus::Ready,
        StageStatus::Rejected,
        StageStatus::Abandoned,
    ])
    .unwrap_or(&StageStatus::Ready)
}

/// Runs the detached aborts until each object that a factory made is dropped.
/// The loop bound only guards against a hang. The assertions check the result.
async fn drain(log: &Log) {
    for _ in 0..64_u8 {
        if log.count(Call::Made) == log.count(Call::Dropped) {
            return;
        }
        yield_now().await;
    }
}

/// Runs `work` to its end, or drops it after the caller yields `yields` times.
/// Each yield first polls `work` again. Returns `None` when `work` is dropped.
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
