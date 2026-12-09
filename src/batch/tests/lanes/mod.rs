//! Tests of lanes: shared flushes across the attempts of several keys.
//!
//! The property runs keys over partitions on a paused clock. Each key runs
//! its attempts one after another, and the attempts of different keys share
//! the lanes of two `Merge` definitions. An attempt is one handler call, or
//! the calls of a run. The oracles compare each attempt with a run of its key
//! alone, and check the log of every object.

mod committed;
mod examples;
mod foreign;
mod mock;
mod script;
mod size;
mod subject;
mod time;

use super::super::{
    AttemptError, BatchConfigurationError, Flushed, Holding, Layout, RunGate, Tables, abort, call,
    clear, end, run, shares, with_gate,
};
use super::probe::{Call, Entry, Fault, HANDLER, Log, ProbeError};
use super::{no_failed_end, paused};
use crate::consumer::middleware::next_call;
use crate::consumer::middleware::run::RunIds;
use crate::consumer::middleware::tests::test_support::MockEventContext;
use crate::consumer::middleware::timeout::run_with_timeout;
use crate::consumer::startup::LaneLimit;
use crate::error::ErrorCategory;
use crate::state::marker::RunList;
use crate::state::session::StageVote;
use crate::state::tests::support::UnavailableState;
use crate::test_util::capture_events;
use color_eyre::eyre::{Result, WrapErr, bail, ensure, eyre};
use futures::future::{join, join_all};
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

/// The failure of a lane test step.
const FAILED: ProbeError = ProbeError(ErrorCategory::Transient);

/// The warning of the handler timeout when it cuts a handler call.
const TIMED_OUT: &str = "Handler exceeded timeout";

/// The error of a lane task that stopped before its subscription closed it.
/// Its members then flush alone, so no other oracle sees the stop.
const STOPPED: &str = "stopped before its subscription closed it";

/// A context of one attempt.
type Context = MockEventContext<Value, UnavailableState<Value>>;

/// The result of one attempt over tables `T`.
type Outcome<T> =
    Result<Flushed<(), <T as Tables>::Objects>, AttemptError<ProbeError, (), <T as Tables>::Error>>;

/// What one attempt did.
struct Ended {
    attempt: Attempt,
    partition: usize,
    /// `None` when the attempt's future dropped.
    ok: Option<bool>,
    took: Duration,
}

/// The parts of one case that each attempt borrows.
struct Harness<'a, S: Subject> {
    tables: &'a S::Tables,
    handles: &'a S::Handles,
    layout: Layout,
    log: &'a Log,
}

/// The attempts of different keys share flushes, and no key sees another.
///
/// Each attempt has the outcome of its key's run alone, and the handler timeout
/// never cuts a handler call. Each record of a successful attempt lands in
/// exactly one successful flush. A prepared object flushes only after the stage
/// of each attempt whose work it holds voted `Ready`. Each object ends once,
/// and each object of a finished attempt that no landed flush covered ends by
/// `abort`. No `abort` or `post_flush` fails, and a group object gets no
/// `post_flush`. A gathering of one never makes a group object, and a group of
/// one member never runs. No group passes its limit, and no member at its limit
/// joins one. No attempt passes the timeout plus three lane limits. After the
/// lanes close, every member place is free. An attempt that may not join a lane
/// never reaches a group. A clean run shares at least one flush. A subscription
/// with fewer than two member places refuses each definition with a linger.
/// No lane task stops before its close. A run joins as one member, and an
/// object without its own size counts the calls of the run.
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
        let log = Log::default();
        // A broken rule can stop the lane task from ever ending a flight, so
        // a probe's report ends the case at once.
        let checked = select! {
            checked = timeout(GUARD, run_case::<S>(&case, &log)) => {
                checked.unwrap_or_else(|_| Err(eyre!("the case hung")))
            }
            () = log.violated() => Err(eyre!("{:?}", log.violations())),
        };
        checked
            .and_then(|()| no_failed_end(&events))
            .and_then(|()| {
                let count = events.count(TIMED_OUT);
                ensure!(count == 0, "the handler timeout cut {count} handler calls");
                let stopped = events.count(STOPPED);
                ensure!(
                    stopped == 0,
                    "{stopped} lane tasks stopped before their close"
                );
                Ok(())
            })
            .wrap_err_with(|| format!("{:#?}", log.entries()))
    })
}

/// Runs every key of `case`, closes the lanes, and checks every oracle.
async fn run_case<S: Subject>(case: &Case, log: &Log) -> Result<()> {
    let layout = Layout {
        rows: case.keys.iter().map(|key| key.attempts.len()).sum(),
        lane_limit: LaneLimit::of(TIMEOUT, STALL)?,
        places: case.places,
        mock: false,
    };
    let registered = S::register(case, log, layout);
    if case.places < 2 {
        let places = case.places;
        let refused = Err(BatchConfigurationError::Places { places });
        ensure!(
            registered.map(drop) == refused,
            "a linger with {places} member places registered"
        );
        return Ok(());
    }
    let (handles, tables, lanes) = registered?;
    let harness = Harness::<S> {
        tables: &tables,
        handles: &handles,
        layout,
        log,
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
    check_objects::<S>(case, &ended, log)?;
    let violations = log.violations();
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
            self.log.stage(id, session.clone(), attempt.vote);
            let context = partition.sibling().with_session(session);
            let begun = Instant::now();
            let ok = self.run_attempt(id, attempt, &context).await;
            ended.push(Ended {
                attempt: *attempt,
                partition: key.partition,
                ok,
                took: begun.elapsed(),
            });
        }
        ended
    }

    /// Runs one attempt under the handler timeout of the timeout layer.
    /// Returns whether it succeeded, and `None` when its future dropped. A
    /// dropped run is cleared, as the guard of the dedup fold does.
    async fn run_attempt(&self, id: usize, attempt: &Attempt, context: &Context) -> Option<bool> {
        let objects = self.handles;
        let join = shares(attempt.demand(), attempt.route == Route::Response);
        let handler = |index: usize| {
            move |holding: Holding<Context, ()>| {
                HANDLER.scope((), async move {
                    sleep(attempt.work).await;
                    for def in (0..2).filter(|&def| attempt.uses[def]) {
                        S::hold(&holding, objects, def, id, attempt.poison[def]).await?;
                    }
                    let failed = attempt.fails && index + 1 == attempt.calls;
                    if failed { Err(FAILED) } else { Ok(()) }
                })
            }
        };
        let timed = async {
            let floor = self.layout.lane_limit.get();
            let ended = if attempt.calls == 1 {
                let work = run(self.tables, &(), floor, join, context.clone(), handler(0));
                run_with_timeout(TIMEOUT, context.clone(), work, "message").await
            } else {
                self.run_calls(attempt.calls, context.clone(), handler, join)
                    .await
            };
            match ended {
                Ok(flushed) => {
                    S::Tables::post_flush(flushed.into_parts().1).await;
                    true
                }
                Err(_) => false,
            }
        };
        match attempt.drop {
            Some(after) => select! {
                ok = timed => Some(ok),
                () = sleep(after) => {
                    if attempt.calls > 1 {
                        clear(self.tables, context);
                    }
                    None
                }
            },
            None => Some(timed.await),
        }
    }

    /// Runs `calls` calls of a run and its end, as the dedup fold does, with
    /// the run budget of the timeout layer. A failed call aborts the run.
    async fn run_calls<F, K>(
        &self,
        calls: usize,
        mut context: Context,
        handler: impl Fn(usize) -> K,
        join: bool,
    ) -> Outcome<S::Tables>
    where
        F: Future<Output = Result<(), ProbeError>>,
        K: FnOnce(Holding<Context, ()>) -> F,
    {
        with_gate(&context, |gate: RunGate<'_>| {
            gate.open_run(&RunIds::for_test());
        });
        for index in 0..calls {
            if index > 0 {
                context = next_call(context).await;
            }
            let limit = with_gate(&context, |gate| gate.call_allowance(TIMEOUT));
            let (limit, start) = (limit.unwrap_or(TIMEOUT), Instant::now());
            let called = call(self.tables, &(), context.clone(), handler(index));
            let called = run_with_timeout(limit, context.clone(), called, "message").await;
            with_gate(&context, |gate| gate.record_call(start.elapsed()));
            if let Err(error) = called {
                abort(self.tables, &context).await;
                return Err(error);
            }
        }
        let limit = with_gate(&context, |gate| gate.end_allowance(TIMEOUT));
        let (floor, list) = (self.layout.lane_limit.get(), RunList::default());
        let work = end(self.tables, &(), floor, join, context.clone(), list, ());
        run_with_timeout(limit.unwrap_or(TIMEOUT), context, work, "run").await
    }
}

/// Checks the outcome and the bound of each attempt.
fn check_attempts(case: &Case, ended: &[Ended], layout: Layout) -> Result<()> {
    let bound = TIMEOUT + layout.lane_limit.get() * 3 + SLACK;
    for (id, end) in ended.iter().enumerate() {
        ensure!(end.took <= bound, "attempt {id} took {:?}", end.took);
        let revoked = case
            .revoke
            .is_some_and(|(partition, _)| partition == end.partition);
        if revoked {
            continue;
        }
        if let Some(ok) = end.ok {
            let model = end.attempt.model(&case.defs);
            ensure!(ok == model, "attempt {id}: ok {ok}, alone {model}");
        }
    }
    Ok(())
}

/// Checks the log of every object of subject `S`.
fn check_objects<S: Subject>(case: &Case, ended: &[Ended], log: &Log) -> Result<()> {
    let entries = log.entries();
    let objects = entries.iter().map(|entry| entry.object).max().unwrap_or(0);
    let calls = |object: usize| entries.iter().filter(move |entry| entry.object == object);
    let landed = |entry: &&Entry| entry.landed();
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
        // Each member object holds the records of one attempt, and the ended
        // attempts keep the order of their ids.
        let grouped = calls(object).any(group);
        let finished = calls(object)
            .find_map(|entry| entry.records.first())
            .and_then(|&id| ended.get(id))
            .is_some_and(|end| end.ok.is_some());
        let owes = S::DROP_ABORTS || (finished && !grouped);
        ensure!(
            !owes || covered || count(Call::Abort) == 1,
            "object {object} did not land and did not abort"
        );
        if grouped {
            ensure!(
                count(Call::PostFlush) == 0,
                "group object {object} got post_flush"
            );
            let stepped = calls(object).find(|entry| {
                matches!(entry.call, Call::PreFlush | Call::Flush) && entry.members.len() < 2
            });
            ensure!(stepped.is_none(), "a group of one member ran: {stepped:?}");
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

    if case.shares {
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

/// The fault of a record that is poisoned or not. A poisoned record fails
/// each step of each object that holds it.
fn fault(poison: bool) -> Fault {
    let failure = poison.then_some(ErrorCategory::Transient);
    Fault {
        prepare: failure,
        flush: failure,
        late: false,
    }
}
