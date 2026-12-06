//! Tests of lanes: shared flushes across the attempts of several keys.
//!
//! The property runs keys over partitions on a paused clock. Each key runs
//! its attempts one after another, and the attempts of different keys share
//! the lanes of two `Merge` definitions. The oracles compare each attempt
//! with a run of its key alone, and check the trace of every object.

mod examples;
mod foreign;
mod mock;
mod probe;
mod script;
mod subject;
mod time;

use super::super::{
    AttemptError, BatchConfigurationError, Flushed, Holding, Layout, Tables, batch, register, run,
    shares,
};
use super::{no_failed_end, paused};
use crate::consumer::event_context::EventContext;
use crate::consumer::middleware::tests::test_support::MockEventContext;
use crate::consumer::middleware::timeout::run_with_timeout;
use crate::state::descriptor::Registered;
use crate::state::session::sealed::StateLifecycle;
use crate::state::session::{LifecycleAccess, StageVote};
use crate::state::tests::support::UnavailableState;
use crate::test_util::capture_events;
use color_eyre::eyre::{Result, WrapErr, bail, ensure, eyre};
use futures::future::{join, join_all};
use probe::{Call, Entry, HANDLER, Make, ProbeError, Script, Step, Trace};
use quickcheck::{QuickCheck, TestResult};
use script::{Attempt, Case, Key, PARTITIONS, Route};
use serde_json::Value;
use std::time::Duration;
use subject::{Subject, Typed};
use tokio::select;
use tokio::time::{Instant, sleep, timeout};
use tracing::Level;

/// The handler timeout.
const TIMEOUT: Duration = Duration::from_secs(1);

/// The stall threshold.
const STALL: Duration = Duration::from_secs(10);

/// The time that an attempt may take beyond its bound.
const SLACK: Duration = Duration::from_millis(10);

/// The hang guard of one case. The bound oracle is the assertion.
const GUARD: Duration = Duration::from_secs(120);

/// The linger of each definition of an example.
const LINGER: Duration = Duration::from_millis(100);

/// The member places of a subscription whose lanes have room for every
/// member.
const PLACES: usize = 128;

/// A context of one attempt.
type Context = MockEventContext<Value, UnavailableState<Value>>;

/// What one attempt did.
struct Ended {
    attempt: Attempt,
    partition: usize,
    /// `None` when the attempt's future dropped.
    ok: Option<bool>,
    took: Duration,
    /// Whether the handler timeout cancelled the attempt.
    cancelled: bool,
}

/// The parts of one case that each attempt borrows.
struct Harness<'a, S: Subject> {
    tables: &'a S::Tables,
    handles: &'a S::Handles,
    layout: Layout,
    trace: &'a Trace,
}

/// The attempts of different keys share flushes, and no key sees another.
///
/// Each attempt has the outcome of its key's run alone, and no handler
/// timeout cancels it. Each record of a successful attempt lands in exactly
/// one successful flush. A prepared object flushes only after the stage of
/// each attempt whose work it holds voted `Ready`. Each object ends once,
/// no `abort` or `post_flush` fails, and a group object gets no `post_flush`.
/// A gathering of one never makes a group object. No attempt passes the
/// timeout plus three lane limits. After the lanes close, every member place
/// is free. An attempt that may not join a lane never reaches a group. A
/// clean run shares at least one flush.
#[test]
fn prop_lane_isolation() {
    QuickCheck::new().quickcheck(isolation::<Typed> as fn(Case) -> TestResult);
}

/// [`prop_lane_isolation`] through the batch of a language client. Each
/// object that no landed flush covers aborts once, also when the future of
/// its attempt drops.
#[test]
fn prop_foreign_lane_isolation() {
    QuickCheck::new().quickcheck(isolation::<foreign::Erased> as fn(Case) -> TestResult);
}

/// The isolation of one case of subject `S`.
fn isolation<S: Subject>(case: Case) -> TestResult {
    let (events, _captured) = capture_events(Level::WARN);
    paused(async move {
        let trace = Trace::default();
        // A broken rule can stop the lane task from ever ending a flight, so
        // a probe's report ends the case at once.
        let checked = select! {
            checked = timeout(GUARD, run_case::<S>(&case, &trace)) => {
                checked.unwrap_or_else(|_| Err(eyre!("the case hung")))
            }
            () = trace.violated() => Err(eyre!("{:?}", trace.violations())),
        };
        checked
            .and_then(|()| no_failed_end(&events))
            .wrap_err_with(|| format!("{:#?}", trace.entries()))
    })
}

/// Runs every key of `case`, closes the lanes, and checks every oracle.
async fn run_case<S: Subject>(case: &Case, trace: &Trace) -> Result<()> {
    let layout = Layout {
        rows: case.keys.iter().map(|key| key.attempts.len()).sum(),
        timeout: TIMEOUT,
        stall: STALL,
        places: case.places,
        mock: false,
    };
    let (handles, tables, lanes) = S::register(case, trace, layout)?;
    let harness = Harness::<S> {
        tables: &tables,
        handles: &handles,
        layout,
        trace,
    };
    let partitions: Vec<Context> = (0..PARTITIONS).map(|_| MockEventContext::new()).collect();

    let mut first = 0;
    let keys = case.keys.iter().map(|key| {
        let start = first;
        first += key.attempts.len();
        harness.run_key(key, start, &partitions[key.partition])
    });
    let keys = join(join_all(keys), async {
        if let Some((partition, at)) = case.revoke {
            sleep(at).await;
            partitions[partition].request_shutdown();
        }
    });
    let ended: Vec<Ended> = if let Some(at) = case.close {
        let closing = async {
            sleep(at).await;
            lanes.close().await;
        };
        join(keys, closing)
            .await
            .0
            .0
            .into_iter()
            .flatten()
            .collect()
    } else {
        let ended = keys.await.0.into_iter().flatten().collect();
        lanes.close().await;
        ended
    };
    // Let each detached abort run.
    sleep(GUARD / 4).await;

    check_attempts(case, &ended, layout)?;
    check_objects::<S>(case, &ended, trace)?;
    let violations = trace.violations();
    ensure!(violations.is_empty(), "{violations:?}");
    let subscription = Tables::subscription(&tables);
    ensure!(
        subscription.is_some_and(|subscription| subscription.unplaced() == subscription.places()),
        "a member place stayed taken after the lanes closed"
    );
    Ok(())
}

impl<S: Subject> Harness<'_, S> {
    /// Runs the attempts of one key in order. `first` is the id of its first
    /// attempt.
    async fn run_key(&self, key: &Key, first: usize, partition: &Context) -> Vec<Ended> {
        let mut ended = Vec::with_capacity(key.attempts.len());
        for (offset, attempt) in key.attempts.iter().enumerate() {
            let id = first + offset;
            let session = UnavailableState::new()
                .with_vote(attempt.vote)
                .with_stage(attempt.stage);
            self.trace.stage(id, session.clone(), attempt.vote);
            let context = partition.sibling().with_session(session);
            if attempt.route == Route::Queued
                && let Ok(session) = context.state(Registered::new(LifecycleAccess))
            {
                session.holds().mark_queued();
            }
            let begun = Instant::now();
            let (ok, cancelled) = self.run_attempt(id, attempt, &context).await;
            ended.push(Ended {
                attempt: *attempt,
                partition: key.partition,
                ok,
                took: begun.elapsed(),
                cancelled,
            });
        }
        ended
    }

    /// Runs one attempt under the handler timeout of the timeout layer.
    /// Returns whether it succeeded, `None` when its future dropped, and
    /// whether the timeout cancelled it.
    async fn run_attempt(
        &self,
        id: usize,
        attempt: &Attempt,
        context: &Context,
    ) -> (Option<bool>, bool) {
        let objects = self.handles;
        let join = shares(attempt.demand(), attempt.route == Route::Response);
        let handler = |holding: Holding<Context, ()>| {
            HANDLER.scope((), async move {
                sleep(attempt.work).await;
                for def in (0..2).filter(|&def| attempt.uses[def]) {
                    S::hold(&holding, objects, def, id, attempt.poison[def]).await?;
                }
                if attempt.fails {
                    Err(ProbeError)
                } else {
                    Ok(())
                }
            })
        };
        let mut cancelled = false;
        let timed = async {
            let floor = self.layout.lane_limit();
            let work = async {
                let result = run(self.tables, &(), floor, join, context.clone(), handler).await;
                // Only the timeout or a revocation cancels the attempt.
                cancelled = context.should_cancel();
                result
            };
            match run_with_timeout(TIMEOUT, context.clone(), work, "message").await {
                Ok(flushed) => {
                    S::Tables::post_flush(flushed.into_parts().1).await;
                    true
                }
                Err(_) => false,
            }
        };
        let ok = match attempt.drop {
            Some(after) => select! {
                ok = timed => Some(ok),
                () = sleep(after) => None,
            },
            None => Some(timed.await),
        };
        (ok, cancelled)
    }
}

/// Checks the outcome, the timeout, and the bound of each attempt.
fn check_attempts(case: &Case, ended: &[Ended], layout: Layout) -> Result<()> {
    let bound = TIMEOUT + layout.lane_limit() * 3 + SLACK;
    for (id, end) in ended.iter().enumerate() {
        ensure!(end.took <= bound, "attempt {id} took {:?}", end.took);
        let revoked = case
            .revoke
            .is_some_and(|(partition, _)| partition == end.partition);
        if revoked {
            continue;
        }
        ensure!(!end.cancelled, "the handler timeout cancelled attempt {id}");
        if let Some(ok) = end.ok {
            let model = end.attempt.model(&case.defs);
            ensure!(ok == model, "attempt {id}: ok {ok}, alone {model}");
        }
    }
    Ok(())
}

/// Checks the trace of every object of subject `S`.
fn check_objects<S: Subject>(case: &Case, ended: &[Ended], trace: &Trace) -> Result<()> {
    let entries = trace.entries();
    let objects = entries.iter().map(|entry| entry.object).max().unwrap_or(0);
    let calls = |object: usize| entries.iter().filter(move |entry| entry.object == object);
    let landed = |entry: &&Entry| entry.call == Call::Flush(true);
    let group = |entry: &Entry| !entry.members.is_empty();

    for object in 1..=objects {
        let count = |call: Call| calls(object).filter(|entry| entry.call == call).count();
        let (made, dropped) = (count(Call::Made), count(Call::Dropped));
        ensure!(
            made == 1 && dropped == 1,
            "object {object} made {made} and dropped {dropped} times"
        );
        ensure!(
            count(Call::Abort) + count(Call::PostFlush) <= 1,
            "object {object} ended twice"
        );
        let covered = entries
            .iter()
            .filter(landed)
            .any(|entry| entry.object == object || entry.members.contains(&object));
        ensure!(
            !(covered && count(Call::Abort) > 0),
            "object {object} aborted after it landed"
        );
        ensure!(
            !S::DROP_ABORTS || covered || count(Call::Abort) == 1,
            "object {object} did not land and did not abort"
        );
        if calls(object).any(group) {
            ensure!(
                count(Call::PostFlush) == 0,
                "group object {object} got post_flush"
            );
            let stepped = calls(object).find(|entry| {
                matches!(entry.call, Call::PreFlush(_) | Call::Flush(_)) && entry.members.len() < 2
            });
            ensure!(
                !case.settled() || stepped.is_none(),
                "a group of one member ran: {stepped:?}"
            );
        }
    }

    for (id, end) in ended.iter().enumerate() {
        let mine = |entry: &&Entry| entry.records.contains(&id);
        if !end.attempt.eligible() {
            let shared = entries.iter().filter(mine).find(|entry| group(entry));
            ensure!(shared.is_none(), "ineligible attempt {id} reached a group");
        }
        let attempt = end.attempt;
        let poisoned = (0..2).any(|def| attempt.uses[def] && attempt.poison[def]);
        if attempt.vote != StageVote::Ready || poisoned {
            let prepared = |entry: &&Entry| case.defs[entry.def].prepares;
            let flushed = entries.iter().filter(landed).filter(mine).find(prepared);
            ensure!(
                flushed.is_none(),
                "attempt {id} failed phase 1, and its prepared work landed: {flushed:?}"
            );
        }
        if end.ok == Some(true) {
            for def in (0..2).filter(|&def| end.attempt.uses[def]) {
                let flushes = entries
                    .iter()
                    .filter(landed)
                    .filter(mine)
                    .filter(|entry| entry.def == def)
                    .count();
                ensure!(
                    flushes == 1,
                    "attempt {id} landed in {flushes} flushes of {def}"
                );
            }
        }
    }

    if case.clean() {
        for def in 0..2 {
            let users = case
                .keys
                .iter()
                .filter(|key| key.attempts.first().is_some_and(|first| first.uses[def]))
                .count();
            let shared = entries
                .iter()
                .filter(landed)
                .any(|entry| entry.def == def && entry.members.len() >= 2);
            if users >= 2 && !shared {
                bail!("a clean run of {users} keys shared no flush of {def}");
            }
        }
    }
    Ok(())
}

/// A linger above the lane limit fails the registration, and one at the
/// limit passes.
#[tokio::test]
async fn linger_past_lane_limit_rejects() -> Result<()> {
    let layout = shared(1);
    let limit = layout.lane_limit();
    let definition = |linger| {
        let script = Script {
            linger,
            ..plain(None)
        };
        batch(Make::new(0, script, &Trace::default())).linger(linger)
    };

    let linger = limit + Duration::from_millis(1);
    let past = register(definition(linger), layout).map(drop);
    let expected = Err(BatchConfigurationError::Linger {
        linger,
        timeout: layout.timeout,
        stall: layout.stall,
    });
    ensure!(
        past == expected,
        "a linger past the lane limit gave {past:?}"
    );
    let (_, _, lanes) = register(definition(limit), layout)?;
    lanes.close().await;
    Ok(())
}

/// Runs one attempt that may join a lane, on a fresh context.
async fn joined<T, Out, E, F, K>(
    tables: &T,
    call: K,
) -> Result<Flushed<Out, T::Objects>, AttemptError<E, Out, T::Error>>
where
    T: Tables,
    F: Future<Output = Result<Out, E>>,
    K: FnOnce(Holding<Context, ()>) -> F,
{
    run(tables, &(), Duration::ZERO, true, Context::new(), call).await
}

/// A layout of `rows` rows whose lanes have room for every member.
fn shared(rows: usize) -> Layout {
    Layout {
        places: PLACES,
        ..Layout::alone(rows)
    }
}

/// The script of an example definition without a prepare that fails at
/// `fails`.
fn plain(fails: Option<Step>) -> Script {
    Script {
        prepares: false,
        threshold: 8,
        fails,
        late: false,
        linger: LINGER,
    }
}
