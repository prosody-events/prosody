//! Tests of mergers: group flushes across the attempts of several keys.
//!
//! The property runs keys over partitions on a paused clock. Each key runs
//! its attempts one after another, and the attempts of different keys share
//! the mergers of two `Merge` definitions. An attempt is one handler call, or
//! the calls of a run. The oracles compare each attempt with a run of its key
//! alone, and check the log of every object.

mod committed;
mod demand;
mod erased;
mod examples;
mod leaf;
mod mock;
mod oracle;
mod script;
mod size;
mod subject;
mod time;

use super::super::{
    AttemptError, BatchConfigurationError, BatchSettings, Flushed, HoldingContext, RunView, Tables,
    attempt, with_run_view,
};
use super::probe::{Fault, Log, ProbeError};
use super::{no_failed_end, paused};
use crate::consumer::DemandType;
use crate::consumer::message::ConsumerRecord;
use crate::consumer::middleware::next_call;
use crate::consumer::middleware::providers::LeafHandler;
use crate::consumer::middleware::run::{CallHandler, RunSource};
use crate::consumer::middleware::tests::test_support::MockEventContext;
use crate::consumer::middleware::timeout::run_with_timeout;
use crate::consumer::startup::FlushBudget;
use crate::error::ErrorCategory;
use crate::state::tests::support::UnavailableState;
use crate::test_util::capture_events;
use color_eyre::eyre::{Result, WrapErr, ensure, eyre};
use futures::future::{join, try_join_all};
use leaf::{Leaf, Records, Scripted};
use quickcheck::{QuickCheck, TestResult};
use script::{Attempt, Case, Key, PARTITIONS};
use serde_json::Value;
use std::time::Duration;
use subject::{Subject, Typed};
use tokio::select;
use tokio::time::{Instant, sleep, timeout};
use tracing::Level;
use uuid::Uuid;

/// The handler timeout.
const TIMEOUT: Duration = Duration::from_secs(1);

/// The stall threshold.
const STALL: Duration = Duration::from_secs(10);

/// The time that an attempt may take beyond its bound.
const SLACK: Duration = Duration::from_millis(10);

/// The hang guard of one case. Only the bound check can fail a case.
const GUARD: Duration = Duration::from_secs(120);

/// The `max_wait` of each definition of an example.
const MAX_WAIT: Duration = Duration::from_millis(100);

/// The member capacity of a subscription whose mergers have room for every
/// member.
const GROUP_CAPACITY: usize = 128;

/// The failure of a merger test step.
const FAILED: ProbeError = ProbeError(ErrorCategory::Transient);

/// The warning of the handler timeout when it stops a handler call.
const TIMED_OUT: &str = "The handler ran longer than PROSODY_TIMEOUT";

/// The error of a merge task that stopped before its subscription closed it.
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
    /// When the attempt ended or its future dropped.
    at: Instant,
}

/// The parts of one case that each attempt borrows.
struct Harness<'a, S: Subject> {
    tables: &'a S::Tables,
    handles: &'a S::Handles,
    settings: BatchSettings,
    log: &'a Log,
}

/// The attempts of different keys share flushes, and no key sees another.
///
/// The outcome rules:
/// - Each attempt has the outcome of its key alone.
/// - The handler timeout never stops a handler call.
/// - Each record of a successful attempt is in exactly one successful flush.
///
/// The object rules:
/// - A pre-flushed object flushes only after the stage of each attempt whose
///   work it holds returned `Ready`.
/// - Each object ends once.
/// - Each object of a finished attempt that no successful flush covered ends by
///   `abort`.
/// - A group object whose step failed ends by `abort`.
/// - No `abort` or `post_flush` fails, and a group object gets no `post_flush`.
///
/// The group rules:
/// - A merger with one member never makes a group object. A group of one member
///   never runs.
/// - No group passes its limit, and no member at its limit joins one.
/// - A member that leaves a group without a pre-flush before its flush ends the
///   group.
/// - A clean run flushes at least one group, whatever the demand of its
///   attempts.
///
/// The time and close rules:
/// - No attempt passes the timeout plus three flush budgets.
/// - After the mergers close, every member place is free.
/// - No merge task stops before its close.
///
/// The configuration rules:
/// - A subscription with fewer than two member capacity refuses each definition
///   with a `max_wait`.
/// - A run joins as one member, and an object without its own size counts the
///   calls of the run.
#[test]
fn prop_merger_isolation() {
    QuickCheck::new().quickcheck(isolation::<Typed> as fn(Case) -> TestResult);
}

/// [`prop_merger_isolation`] through the batch of a language client. Each
/// object that no successful flush covers aborts once, including when the
/// future of its attempt drops.
#[test]
fn prop_erased_merger_isolation() {
    QuickCheck::new().quickcheck(isolation::<erased::Erased> as fn(Case) -> TestResult);
}

/// The isolation of one case of subject `S`.
fn isolation<S: Subject>(case: Case) -> TestResult {
    let (events, _captured) = capture_events(Level::WARN);
    paused(async move {
        let log = Log::default();
        // A broken rule can stop the merge task from ever ending a group, so
        // a probe's report ends the case immediately.
        let checked = select! {
            checked = timeout(GUARD, async { run_case::<S>(&case, &log).await.map(drop) }) => {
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
                    "{stopped} merger tasks stopped before their close"
                );
                Ok(())
            })
            .wrap_err_with(|| format!("{:#?}", log.entries()))
    })
}

/// Runs every key of `case`, closes the mergers, and checks every oracle.
/// Returns what each attempt did.
async fn run_case<S: Subject>(case: &Case, log: &Log) -> Result<Vec<Ended>> {
    let settings = BatchSettings {
        rows: case.keys.iter().map(|key| key.attempts.len()).sum(),
        flush_budget: FlushBudget::of(TIMEOUT, STALL)?,
        capacity: case.capacity,
        mock: false,
    };
    let registered = S::register(case, log, settings);
    if case.capacity < 2 {
        let capacity = case.capacity;
        let refused = Err(BatchConfigurationError::GroupCapacityTooSmall { capacity });
        ensure!(
            registered.map(drop) == refused,
            "a max_wait with {capacity} member capacity registered"
        );
        return Ok(Vec::new());
    }
    let (handles, tables, mergers) = registered?;
    let harness = Harness::<S> {
        tables: &tables,
        handles: &handles,
        settings,
        log,
    };
    let partitions: Vec<Context> = (0..PARTITIONS).map(|_| MockEventContext::new()).collect();

    let mut first = 0;
    let keys = case.keys.iter().map(|key| {
        let start = first;
        first += key.attempts.len();
        harness.run_key(key, start, &partitions[key.partition])
    });
    let keys = join(try_join_all(keys), async {
        if let Some((partition, at)) = case.revoke {
            sleep(at).await;
            partitions[partition].request_shutdown();
        }
    });
    let ended: Vec<Ended> = if let Some(at) = case.close {
        let closing = async {
            sleep(at).await;
            mergers.close().await;
        };
        join(keys, closing)
            .await
            .0
            .0?
            .into_iter()
            .flatten()
            .collect()
    } else {
        let ended = keys.await.0?.into_iter().flatten().collect();
        mergers.close().await;
        ended
    };
    // Let each detached abort run.
    sleep(GUARD / 4).await;

    oracle::check_attempts(case, &ended, settings)?;
    oracle::check_objects::<S>(case, &ended, log)?;
    let violations = log.violations();
    ensure!(violations.is_empty(), "{violations:?}");
    let subscription = Tables::subscription(&tables);
    ensure!(
        subscription.is_some_and(|subscription| subscription.unused() == subscription.capacity()),
        "a member place stayed taken after the mergers closed"
    );
    Ok(ended)
}

impl<S: Subject> Harness<'_, S> {
    /// Runs the attempts of one key in order. `first` is the id of its first
    /// attempt.
    async fn run_key(&self, key: &Key, first: usize, partition: &Context) -> Result<Vec<Ended>> {
        let mut ended = Vec::with_capacity(key.attempts.len());
        for (offset, attempt) in key.attempts.iter().enumerate() {
            let id = first + offset;
            let session = UnavailableState::new()
                .with_status(attempt.status)
                .with_stage(attempt.stage);
            self.log.stage(id, session.clone(), attempt.status);
            let context = partition.sibling().with_session(session);
            let begun = Instant::now();
            let ok = self.run_attempt(id, attempt, &context).await?;
            ended.push(Ended {
                attempt: *attempt,
                partition: key.partition,
                ok,
                took: begun.elapsed(),
                at: Instant::now(),
            });
        }
        Ok(ended)
    }

    /// Runs one attempt through the leaf handler, under the handler timeout
    /// of the timeout layer. Returns whether it succeeded, and `None` when
    /// its future dropped. A dropped run is cleared in the same way as the
    /// guard of the dedup middleware clears it.
    async fn run_attempt(
        &self,
        id: usize,
        attempt: &Attempt,
        context: &Context,
    ) -> Result<Option<bool>> {
        let handler = Scripted::<S>::new(id, *attempt, self.handles.clone());
        let budget = self.settings.flush_budget;
        let leaf = LeafHandler::with_tables(handler, self.tables.clone(), (), budget);
        let timed = async {
            let ended = if attempt.calls == 1 {
                let work = leaf::single(&leaf, attempt, context.clone());
                run_with_timeout(TIMEOUT, context.clone(), work, "message").await?
            } else {
                self.run_calls(&leaf, Records::new(attempt)?, context.clone())
                    .await
            };
            Ok::<_, color_eyre::Report>(match ended {
                Ok(flushed) => {
                    self.tables.post_flush(flushed.into_parts().1).await;
                    true
                }
                Err(_) => false,
            })
        };
        Ok(match attempt.drop {
            // The attempt polls first, so a drop at the instant that its work
            // ends gives one outcome.
            Some(after) => select! {
                biased;
                ok = timed => Some(ok?),
                () = sleep(after) => {
                    if attempt.calls > 1 {
                        leaf.clear(context);
                    }
                    None
                }
            },
            None => Some(timed.await?),
        })
    }

    /// Runs the calls of the run of `source` through `leaf`, then its end, as
    /// the dedup middleware does, with the run timeout of the timeout layer.
    /// A failed call aborts the run. The test has no handler stack, so it
    /// repeats how the timeout layer times a run.
    /// `run_end_gets_the_rest_of_the_timeout` tests that layer.
    async fn run_calls(
        &self,
        leaf: &Leaf<S, S::Tables>,
        mut source: Records,
        context: Context,
    ) -> Outcome<S::Tables> {
        with_run_view(&context, |gate: RunView<'_>| {
            gate.open_run();
        });
        let (head, id) = source.head();
        let first = run_call(leaf, &context, (head, id), source.demand(0)).await?;
        let mut ran = 1;
        while let Some(record) = source.next().await {
            next_call(&context).await;
            run_call(leaf, &context, record, source.demand(ran)).await?;
            ran += 1;
        }
        let limit = with_run_view(&context, |gate| gate.end_allowance(TIMEOUT));
        let work = leaf.end(context.clone(), &source, ran, first);
        run_with_timeout(limit.unwrap_or(TIMEOUT), context, work, "run").await
    }
}

/// Runs one call of a run through `leaf`, with the run's call allowance. A
/// failed call aborts the run.
async fn run_call<S: Subject>(
    leaf: &Leaf<S, S::Tables>,
    context: &Context,
    (record, id): (ConsumerRecord<Value>, Uuid),
    demand: DemandType,
) -> Outcome<S::Tables> {
    let limit = with_run_view(context, |gate| gate.call_allowance(TIMEOUT));
    let (limit, start) = (limit.unwrap_or(TIMEOUT), Instant::now());
    let called = leaf.call(context.clone(), record, id, demand);
    let called = run_with_timeout(limit, context.clone(), called, "message").await;
    with_run_view(context, |gate| gate.record_call(start.elapsed()));
    if called.is_err() {
        leaf.abort(context.clone()).await;
    }
    called
}

/// Runs one attempt on a fresh context, with no phase floor.
async fn joined<T, Out, E, F, K>(
    tables: &T,
    call: K,
) -> Result<Flushed<Out, T::Objects>, AttemptError<E, Out, T::Error>>
where
    T: Tables,
    F: Future<Output = Result<Out, E>>,
    K: FnOnce(HoldingContext<Context, ()>) -> F,
{
    attempt(tables, &(), Duration::ZERO, Context::new(), call).await
}

/// Batch settings of `rows` rows whose mergers have room for every member.
fn in_groups(rows: usize) -> BatchSettings {
    BatchSettings {
        capacity: GROUP_CAPACITY,
        ..BatchSettings::without_groups(rows)
    }
}

/// The fault of a record that is poisoned or not. A poisoned record fails
/// each step of each object that holds it.
fn fault(poison: bool) -> Fault {
    let failure = poison.then_some(ErrorCategory::Transient);
    Fault {
        pre_flush: failure,
        flush: failure,
        late: false,
    }
}
