//! The publication of held sends by a commit inside a handler call.
//!
//! An attempt usually publishes its held sends at its end. A whole context
//! commit and a collection commit publish them earlier, and a deferred message
//! and a timer publish them for an event that is not the message. These
//! fixtures check those callers on the memory stores, for an ordinary source
//! partition and for one that sends transactionally. A next owner gets the
//! same stores, as after a reassignment.
//!
//! Each check counts the calls and the copies of each record apart. A retry
//! of the current call is an extra call, and it can publish an extra copy.
//! A flush that publishes twice, or a recovery resend, is an extra copy with
//! no call. Each event has a known number of calls and copies.

use std::future::{pending, ready};
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use color_eyre::eyre::{Result, bail, ensure};
use parking_lot::Mutex;
use serde_json::{Value, json};
use tokio::select;
use tokio::sync::{Notify, watch};
use uuid::Uuid;

use super::{Adapter, COUNT};
use crate::Topic;
use crate::batch::tests::held::model::Model as Producer;
use crate::codec::JsonCodec;
use crate::consumer::DemandType;
use crate::consumer::event_context::EventContext;
use crate::consumer::message::ConsumerMessage;
use crate::consumer::middleware::FallibleHandler;
use crate::consumer::middleware::deduplication::{
    DeduplicationHandler, DeduplicationStore, MemoryDeduplicationStore,
};
use crate::consumer::middleware::providers::LeafHandler;
use crate::consumer::middleware::tests::test_support::TestError;
use crate::consumer::partition::dispatch::Services;
use crate::consumer::partition::{ShutdownPhase, Stop};
use crate::consumer::startup::FlushBudget;
use crate::decision::Decision;
use crate::decision::limits::TRANSACTION;
use crate::error::{ClassifyError, ErrorCategory};
use crate::record::{RecordId, Sender};
use crate::state::descriptor::{Registered, value_state};
use crate::tests::transactional::broker::Broker;
use crate::timers::{TimerManager, TimerType, Trigger};
use selected::{Log, check_commit_run};
use split::Shape;

mod checkpoint;
mod deferred;
mod full;
mod resume;
mod selected;
mod split;
mod timer;
mod timeout;

/// The topic of the records that the calls send.
/// The hang guard of each fixture wait. It is never the assertion.
const GUARD: Duration = Duration::from_secs(600);

const SENDS: &str = "notices";

/// The key of every event of the fixtures.
const KEY: &str = "k0";

/// How a commit of the committing call ended: `Ok`, the category of its
/// error, or `Err(None)` when the call left it.
type Outcome = Result<(), Option<ErrorCategory>>;

/// The dedup filter over the dedup store `D` and the leaf handler.
type Filter<D> = DeduplicationHandler<LeafHandler<Publisher, (), Producer>, D>;

/// The commit that the committing call asks for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Commit {
    /// `context.commit()`.
    Whole,
    /// `commit()` of the count collection.
    Collection,
    /// `context.commit()`, which the first attempt of the call stops to wait
    /// for at the point that `Leave` names. A partition with no transaction
    /// never reaches it, so its call waits as for `Whole`.
    Left(Leave),
}

/// Where the first attempt of a call stops to wait for its whole commit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Leave {
    /// Once the broker holds a record of the serve, before the commit takes
    /// the transaction.
    Serve,
    /// Once the publish starts to abort the transaction that the commit took.
    /// The broker holds the abort until the call returns. A publish that does
    /// not abort lets the call wait as for `Whole`.
    Abort,
}

/// What the call of one event does after its send.
#[derive(Clone, Copy, Debug)]
struct Plan {
    /// The index of the event whose call commits.
    at: usize,
    commit: Commit,
    /// The attempt in which the committing call first returns `Ok`. The
    /// earlier attempts fail `Transient` after the commit.
    heals: usize,
    /// Whether the first attempt of the committing call never returns after
    /// its commit, as at a crash.
    crash: bool,
    /// Whether each attempt of the committing call before `heals` sends over
    /// the call limit after its commit.
    overflows: bool,
}

/// What a commit of the committing call saw when it returned.
#[derive(Clone, Debug)]
struct Seen {
    /// The attempt of the committing call.
    attempt: usize,
    outcome: Outcome,
    /// The decisions that the coordinator saved during the commit.
    decisions: Vec<Decision>,
    /// The indices of the events whose dedup id had a record.
    retired: Vec<usize>,
    /// The tag and the identity of each record that the broker confirmed.
    published: Vec<(u8, RecordId)>,
}

/// What the calls of the fixtures did, shared by every owner of the
/// partition.
#[derive(Clone, Default)]
struct Tally {
    /// The outbox of an ordinary partition.
    producer: Producer,
    /// The broker of a partition that sends transactionally.
    broker: Broker,
    /// The decisions of a partition that sends transactionally.
    decisions: Log,
    /// The event index of each handler call, in call order. Each call
    /// publishes its record once: at its commit, or at the end of its
    /// attempt.
    calls: Arc<Mutex<Vec<usize>>>,
    /// What each commit of the committing call saw.
    seen: Arc<Mutex<Vec<Seen>>>,
    /// Notified at the crash point of the committing call.
    crashed: Arc<Notify>,
    /// Set when the committing call runs more often than any plan allows.
    runaway: Arc<AtomicBool>,
    /// The event and the error of each send that the call limit refused.
    refused: Arc<Mutex<Vec<(usize, String)>>>,
}

/// The leaf of the fixtures. Each call writes the count collection, if
/// `writes`, and sends the records of its shape. Its first record has the
/// event index as its tag. The call of the event at `plan.at` then commits. A
/// timer call can also schedule a replacement at its own time.
#[derive(Clone)]
struct Publisher {
    plan: Plan,
    /// Whether each call writes the count collection. A call without a write
    /// stages no cells, so only its decision names its dedup id.
    writes: bool,
    reschedule: bool,
    /// The dedup id of each event, by index.
    ids: Arc<[Uuid]>,
    /// The sends of the call of each event, by index. The call of an event
    /// past the end sends one record, and fails when its send fails.
    shapes: Arc<[Shape]>,
    dedup: MemoryDeduplicationStore,
    tally: Tally,
}

/// What one commit of the committing call must see.
struct Expect {
    outcome: Outcome,
    /// The events whose dedup ids have a record.
    retired: Vec<usize>,
    /// The copies of the call's own record.
    own: usize,
    /// Whether the record of each earlier event is visible.
    earlier: bool,
    /// The events that the decision of the commit names, and its record
    /// count. `None` when the commit saves no decision.
    decision: Option<(Range<usize>, usize)>,
}

/// The timers, the shutdown signal and the partition stop that each owner
/// of the partition shares.
pub(super) struct Shared {
    pub(super) timers: TimerManager<Adapter>,
    pub(super) shutdown_rx: watch::Receiver<ShutdownPhase>,
    pub(super) stop: Stop,
}

impl Shared {
    /// The services of an owner whose state manager is `manager`.
    pub(super) fn services<'a, M>(&'a self, manager: &'a M) -> Services<'a, Adapter, M> {
        Services {
            shutdown_rx: &self.shutdown_rx,
            timer_manager: &self.timers,
            state_manager: manager,
            stop: &self.stop,
        }
    }
}

impl Tally {
    /// The tag and the identity of each published record.
    fn published(&self) -> Vec<(u8, RecordId)> {
        let mut published = self.producer.published();
        published.extend(self.broker.published());
        published
    }

    /// Checks that `commits` commits of the call of the event at `at`
    /// returned, and that each saw what `expect(attempt)` says. `ids` are the
    /// dedup ids of the events.
    fn check_commits(
        &self,
        at: usize,
        commits: usize,
        ids: &[Uuid],
        expect: impl Fn(usize) -> Expect,
    ) -> Result<()> {
        let own = u8::try_from(at)?;
        let seen = self.seen.lock();
        ensure!(
            seen.len() == commits,
            "{} commits returned, expected {commits}",
            seen.len()
        );
        for seen in seen.iter() {
            let expect = expect(seen.attempt);
            ensure!(
                seen.outcome == expect.outcome && seen.retired == expect.retired,
                "a commit ended with {:?} and retired {:?}, expected {:?} and {:?}",
                seen.outcome,
                seen.retired,
                expect.outcome,
                expect.retired
            );
            let copies = seen.published.iter().filter(|(tag, _)| *tag == own).count();
            ensure!(
                copies == expect.own,
                "a commit returned with {copies} copies of its record, expected {}: {seen:?}",
                expect.own
            );
            for tag in 0..own {
                ensure!(
                    seen.published.iter().any(|(by, _)| *by == tag) == expect.earlier,
                    "a commit returned with the wrong visibility of event {tag}: {seen:?}"
                );
            }
            match (expect.decision, seen.decisions.as_slice()) {
                (None, []) => {}
                (Some((named, outputs)), [decision]) => {
                    let [run] = decision.runs() else {
                        bail!("a commit decided {decision:?}");
                    };
                    check_commit_run(run, ids, named, outputs)?;
                }
                (expected, decisions) => {
                    bail!("a commit saved {decisions:?}, expected {expected:?}")
                }
            }
        }
        Ok(())
    }

    /// Checks the calls and the copies of each record of the events
    /// `0..events`. The event at `index` has `expect(index)` calls and
    /// copies. `source(index)` is the send source of the event: each copy
    /// carries the identity that it derives.
    fn check(
        &self,
        events: usize,
        expect: impl Fn(usize) -> (usize, usize),
        source: impl Fn(usize) -> Uuid,
    ) -> Result<()> {
        let published = self.published();
        let calls = self.calls.lock().clone();
        for index in 0..events {
            let tag = u8::try_from(index)?;
            let (want_calls, want_copies) = expect(index);
            let copies = published.iter().filter(|(by, _)| *by == tag).count();
            let calls = calls.iter().filter(|&&by| by == index).count();
            ensure!(
                calls == want_calls,
                "event {index}: {calls} calls, expected {want_calls}, so the current call ran \
                 again a wrong number of times"
            );
            ensure!(
                copies == want_copies,
                "event {index}: {copies} copies for {calls} calls, expected {want_copies}, so a \
                 flush published twice or lost its record"
            );
            let identity = identity(source(index), tag);
            for (_, id) in published.iter().filter(|(by, _)| *by == tag) {
                ensure!(
                    *id == identity,
                    "event {index}: a copy has the identity {id:?}, expected {identity:?}"
                );
            }
        }
        Ok(())
    }
}

impl Publisher {
    /// Runs the call of the event at `index`.
    async fn call<C>(&self, context: C, index: usize) -> Result<usize, TestError>
    where
        C: EventContext<Payload = Value>,
    {
        let attempt = {
            let mut calls = self.tally.calls.lock();
            calls.push(index);
            calls.iter().filter(|&&call| call == index).count()
        };
        let count = context
            .state(Registered::new(value_state::<JsonCodec>(COUNT)))
            .map_err(terminal)?;
        if self.writes {
            count.set(json!(index)).await.map_err(terminal)?;
        }
        match self.shapes.get(index) {
            Some(shape) => shape.send(&context, index, attempt, &self.tally.refused),
            None => (context.send(Topic::from(SENDS), KEY, json!({ "tag": index })))
                .map_err(terminal)?,
        }
        if index != self.plan.at {
            return Ok(index);
        }
        // A commit that fails every attempt stalls the key. The call stops,
        // so the hang guard of the test fires at once.
        if attempt > self.plan.heals.max(2) {
            self.tally.runaway.store(true, Ordering::SeqCst);
            pending::<()>().await;
        }

        let logged = self.tally.decisions.lock().len();
        let broker = &self.tally.broker;
        let leaves = |leave| attempt == 1 && self.plan.commit == Commit::Left(leave);
        // The guard drops when the call returns.
        let _held = if leaves(Leave::Abort) {
            Some(broker.hold_aborts().await)
        } else {
            None
        };
        let outcome = match self.plan.commit {
            Commit::Left(Leave::Serve) if leaves(Leave::Serve) => select! {
                biased;
                () = broker.enqueued() => Err(None),
                result = context.commit() => outcome(result),
            },
            Commit::Left(Leave::Abort) if leaves(Leave::Abort) => select! {
                biased;
                () = broker.aborting() => Err(None),
                result = context.commit() => outcome(result),
            },
            Commit::Whole | Commit::Left(_) => outcome(context.commit().await),
            Commit::Collection => outcome(count.commit().await),
        };
        let decisions = self.tally.decisions.lock()[logged..]
            .iter()
            .map(|logged| logged.decision.clone())
            .collect();
        let mut retired = Vec::with_capacity(self.ids.len());
        for (by, id) in self.ids.iter().enumerate() {
            if self.dedup.exists(*id).await.map_err(terminal)? {
                retired.push(by);
            }
        }
        self.tally.seen.lock().push(Seen {
            attempt,
            outcome,
            decisions,
            retired,
            published: self.tally.published(),
        });
        if self.plan.crash && attempt == 1 {
            self.tally.crashed.notify_one();
            pending::<()>().await;
        }
        if attempt < self.plan.heals {
            if self.plan.overflows {
                self.overflow(&context, index);
            }
            return Err(TestError(ErrorCategory::Transient));
        }
        Ok(index)
    }

    /// Sends [`TRANSACTION`] more records of the event at `index`, and
    /// records the error of each send that fails. The record that the commit
    /// published counts, so only the last send exceeds the call limit.
    fn overflow<C>(&self, context: &C, index: usize)
    where
        C: EventContext<Payload = Value>,
    {
        for _ in 0..TRANSACTION.records {
            if let Err(error) = context.send(Topic::from(SENDS), KEY, json!({ "tag": index })) {
                self.tally.refused.lock().push((index, error.to_string()));
            }
        }
    }
}

impl FallibleHandler for Publisher {
    type Error = TestError;
    type Output = usize;
    type Payload = Value;

    async fn on_message<C>(
        &self,
        context: C,
        message: ConsumerMessage<Value>,
        _demand_type: DemandType,
    ) -> Result<usize, TestError>
    where
        C: EventContext<Payload = Value>,
    {
        let index = usize::try_from(message.offset()).map_err(terminal)?;
        self.call(context, index).await
    }

    /// The fixtures send no excise.
    fn on_excise<C>(
        &self,
        _context: C,
        _message: ConsumerMessage<()>,
        _demand_type: DemandType,
    ) -> impl Future<Output = Result<usize, TestError>> + Send
    where
        C: EventContext<Payload = Value>,
    {
        ready(Err(TestError(ErrorCategory::Terminal)))
    }

    async fn on_timer<C>(
        &self,
        context: C,
        trigger: Trigger,
        _demand_type: DemandType,
    ) -> Result<usize, TestError>
    where
        C: EventContext<Payload = Value>,
    {
        if self.reschedule {
            context
                .schedule(trigger.time, TimerType::Application)
                .await
                .map_err(terminal)?;
        }
        self.call(context, 0).await
    }

    async fn shutdown(self) {}
}

/// The dedup filter over `dedup`, and the leaf handler over `publisher` with
/// the producer of its tally.
fn filter<D: DeduplicationStore>(publisher: Publisher, dedup: D) -> Filter<D> {
    let producer = publisher.tally.producer.clone();
    DeduplicationHandler {
        inner: LeafHandler::with_tables(publisher, (), producer, FlushBudget::DEFAULT),
        store: dedup,
    }
}

/// The error of a fixture step that must not fail.
/// The outcome of a commit that returned `result`.
fn outcome<T, E: ClassifyError>(result: Result<T, E>) -> Outcome {
    result
        .map(drop)
        .map_err(|error| Some(error.classify_error()))
}

fn terminal<E>(_error: E) -> TestError {
    TestError(ErrorCategory::Terminal)
}

/// The identity of the first record that a call with the send source
/// `source` sends with the tag `tag`.
fn identity(source: Uuid, tag: u8) -> RecordId {
    let sender = Sender::Handler { source, sends: 0 };
    RecordId::derived(sender, Topic::from(SENDS), KEY, Some(&[tag]))
}
