//! A deferred timer stays in the queue until its retry commits.
//!
//! Each trace fires application timers and retry timers of one key. The
//! handler changes its timers, writes keyed state, and can commit in the
//! middle of its call. Each call runs through the real leaf, the defer
//! handler, and the real settle boundary. A model of the queue, the timer
//! store, and the keyed state follows each step.
//!
//! A store that rejects the first write of `dequeue` leaves the durable state
//! of a process that stops between the commit and the removal.

use super::*;
use crate::JsonCodec;
use crate::batch::tests::held::model::{Model as Producer, Reply};
use crate::consumer::middleware::deduplication::MemoryDeduplicationStore;
use crate::consumer::middleware::tests::test_support::faults::FaultKind;
use crate::consumer::middleware::tests::test_support::{
    MockEventContext, RecordingTimer, TestError, committed_json_value,
};
use crate::consumer::middleware::{LeafHandler, One, settle};
use crate::consumer::startup::FlushBudget;
use crate::error::ErrorCategory;
use crate::loader::MemoryLoader;
use crate::state::descriptor::value_state;
use crate::state::dirty::DirtyStore;
use crate::state::memory::{MemoryCellStore, MemoryCells};
use crate::state::registry::{CollectionDef, CollectionDefRegistry};
use crate::state::session::LifecycleAccess;
use crate::state::session::sealed::StateLifecycle;
use crate::state::tests::cell_suite::{FailingCellStore, Poison};
use crate::state::tests::support::session_over;
use crate::state::{EventRef, StateKey, StateName, TimerEventRef};
use crate::timers::UncommittedTimer;
use crate::timers::change::tests::{Call, TIMES, instants, issue};
use color_eyre::eyre::{Result, ensure};
use quickcheck::{Arbitrary, Gen, QuickCheck};
use serde_json::{Value, json};
use std::collections::BTreeSet;
use std::sync::atomic::Ordering;
use store::StoreOp;
use uuid::Uuid;

const APPLICATION: TimerType = TimerType::Application;

/// The collection that each call writes.
const COUNT: &str = "count";

/// The times of the application timers. The indices of a trace name them.
type Instants = [CompactDateTime; TIMES];

/// The timers of a key before its first step, and the steps. `queued` marks
/// the times that are already deferred. All times are in the future, as an
/// entry that an earlier release added before the timer fired.
#[derive(Clone, Debug)]
struct Trace {
    queued: [bool; TIMES],
    steps: Vec<Step>,
}

/// One timer that fires, and the handler call that it can cause.
#[derive(Clone, Debug)]
struct Step {
    /// The application timer that fires, if it is scheduled. `None` fires the
    /// retry timer.
    fires: Option<u8>,
    calls: Vec<Call>,
    /// Whether the handler commits after `calls` and then makes `later`.
    commits: bool,
    later: Vec<Call>,
    end: End,
}

/// How a step ends when it calls the handler.
#[derive(Clone, Copy, Debug)]
enum End {
    /// The source commits.
    Commits,
    /// The handler succeeds, and the delivery of its send fails.
    SendFails,
    /// The handler fails with a permanent error.
    Rejects,
    /// The stack succeeds. Then shutdown stops the promote.
    Abandons,
    /// A commit of the handler gave the event to recovery, and the handler
    /// fails with this error.
    Recovers(ErrorCategory),
    /// The source commits. Then this operation of `dequeue` fails.
    DequeueFails(StoreOp, FaultKind),
}

/// What the key must hold.
#[derive(Debug)]
struct Model {
    queue: BTreeSet<CompactDateTime>,
    timers: BTreeSet<CompactDateTime>,
    retry_count: u32,
}

/// What one handler call saw.
#[derive(Debug, Default, PartialEq)]
struct Seen {
    /// The time of the timer that the handler ran.
    ran: Option<CompactDateTime>,
    /// The timers that `scheduled` gave after each group of calls.
    listed: Vec<Vec<CompactDateTime>>,
    /// Whether the hook was `after_commit`.
    applied: Option<bool>,
}

/// The handler of one step.
#[derive(Clone)]
struct Script {
    step: Step,
    /// The number of the step. The call writes twice this number, and one
    /// more after its commit.
    index: u32,
    instants: Instants,
    seen: Arc<Mutex<Seen>>,
}

/// The timers and the queue of one key, which outlive each step.
struct Fixture {
    instants: Instants,
    key: Key,
    queue: FailableTimerStore<MemoryTimerDeferStore>,
    timers: MockEventContext,
}

/// A retry keeps its queue entry until its commit, whatever the handler does
/// to the timers and however the call ends.
///
/// - Each retry runs the head. An entry runs again after each end that does not
///   commit its retry.
/// - A timer that the handler schedules stays in the timer store until it
///   fires. It never joins the queue early.
/// - A queue with an entry always has a retry timer. A failed removal delays
///   that timer.
/// - A failed `dequeue` keeps the promoted state.
#[test]
fn prop_a_retry_keeps_its_entry_until_its_commit() {
    fn property(trace: Trace) -> Result<()> {
        TEST_RUNTIME.block_on(run(trace))
    }
    QuickCheck::new().quickcheck(property as fn(Trace) -> Result<()>);
}

async fn run(trace: Trace) -> Result<()> {
    let instants = instants()?;
    let fixture = Fixture {
        instants,
        key: Arc::from("key"),
        queue: FailableTimerStore::new(MemoryTimerDeferStore::default(), TimerCapture::default()),
        timers: MockEventContext::new(),
    };
    let mut model = Model {
        queue: BTreeSet::new(),
        timers: BTreeSet::new(),
        retry_count: 0,
    };
    for (time, _) in instants
        .into_iter()
        .zip(trace.queued)
        .filter(|(_, queued)| *queued)
    {
        let trigger = Trigger::for_testing(fixture.key.clone(), time, APPLICATION);
        fixture.queue.append_deferred_timer(&trigger).await?;
        fixture
            .timers
            .clear_and_schedule(time, TimerType::DeferredTimer)
            .await?;
        model.queue.insert(time);
    }

    for (index, step) in trace.steps.into_iter().enumerate() {
        fixture
            .step(&mut model, u32::try_from(index)?, step)
            .await?;
    }
    Ok(())
}

impl Fixture {
    /// Fires the timer of `step`, and compares the key with `model`.
    async fn step(&self, model: &mut Model, index: u32, step: Step) -> Result<()> {
        let Some(trigger) = self.fire(&step).await? else {
            return Ok(());
        };
        let started = CompactDateTime::now()?;
        let mut registry = CollectionDefRegistry::default();
        registry.register(&value_state::<JsonCodec>(COUNT), CollectionDef::new(None))?;
        let cells = MemoryCellStore::new(MemoryCells::new());
        let poison = Arc::default();
        let state_key = StateKey::new(Uuid::nil(), self.key.clone());
        let session = session_over(
            FailingCellStore::with_handle(cells.clone(), Arc::clone(&poison)),
            MemoryDeduplicationStore::new(),
            MemoryLoader::<Value>::new(),
            &Arc::new(registry),
            state_key.clone(),
            EventRef::Timer(TimerEventRef::new(
                trigger.timer_type,
                trigger.time,
                trigger.tag,
            )),
            Arc::new(DirtyStore::new()),
        );
        let context = self.timers.clone().with_session(session);
        let replies: &[Reply] = match step.end {
            End::SendFails => &[Reply::Fails(0)],
            _ => &[],
        };
        let script = Script {
            step: step.clone(),
            index,
            instants: self.instants,
            seen: Arc::default(),
        };
        let leaf = LeafHandler::with_tables(
            script.clone(),
            (),
            Producer::new(replies, None),
            FlushBudget::DEFAULT,
        );
        let handler = defer_handler(leaf, self.queue.clone(), Topic::from("topic"), 0)?;

        let (timer, committed, _) = RecordingTimer::new(trigger.clone());
        let (source, guard) = timer.into_inner();
        let result = handler
            .on_timer(context.clone(), source, DemandType::Normal)
            .await;
        // The handler can call each operation that fails here, so the faults
        // start only after the stack returns.
        if script.seen.lock().ran.is_some() {
            match step.end {
                End::Abandons => {
                    let name = StateName::try_new(COUNT)?;
                    *poison.lock() = Some(Poison::Evidence(name, ErrorCategory::Transient));
                    context.request_shutdown();
                }
                End::DequeueFails(op, kind) => self.queue.next_fault.set(Some((op, kind))),
                _ => {}
            }
        }
        settle(&handler, context.clone(), One(guard, result)).await;
        self.queue.next_fault.set(None);
        context.reassign();

        let committed = committed.load(Ordering::SeqCst) == 1;
        if !committed {
            // The source fires again after redelivery.
            context.schedule(trigger.time, trigger.timer_type).await?;
        }
        let (seen, value) = model.apply(&self.instants, &step, &trigger, index);
        ensure!(
            *script.seen.lock() == seen,
            "the handler saw {:?}, expected {seen:?}",
            script.seen.lock()
        );
        ensure!(
            committed
                == (seen.ran.is_none() || !matches!(step.end, End::Abandons | End::Recovers(_))),
            "the source has the wrong end: committed {committed}"
        );
        let state = committed_json_value(&cells, state_key, COUNT).await?;
        ensure!(
            state == value.map(|value| json!(value)),
            "the committed state is {state:?}, expected {value:?}"
        );
        self.check(model).await?;

        // The retry timer that covered a rejected removal is due at once.
        let rejected = matches!(step.end, End::DequeueFails(StoreOp::Remove, _));
        let retries = self.timers.durable_scheduled(TimerType::DeferredTimer);
        ensure!(
            !rejected || step.fires.is_some() || retries.iter().all(|time| *time > started),
            "a rejected removal left the retry timer at {retries:?}, with no delay"
        );
        Ok(())
    }

    /// Takes the timer that fires in `step` from the timer store. `None` when
    /// the store has no such timer.
    async fn fire(&self, step: &Step) -> Result<Option<Trigger>> {
        let timer_type = match step.fires {
            Some(_) => APPLICATION,
            None => TimerType::DeferredTimer,
        };
        let scheduled = self.timers.durable_scheduled(timer_type);
        let time = scheduled.into_iter().find(|time| {
            step.fires
                .is_none_or(|index| *time == self.instants[usize::from(index)])
        });
        let Some(time) = time else {
            return Ok(None);
        };
        self.timers.unschedule(time, timer_type).await?;
        Ok(Some(Trigger::for_testing(
            self.key.clone(),
            time,
            timer_type,
        )))
    }

    /// Compares the queue and the timers with `model`.
    async fn check(&self, model: &Model) -> Result<()> {
        let queue = self.queue.deferred_times(&self.key).await?;
        ensure!(
            queue.iter().eq(&model.queue),
            "the queue holds {queue:?}, expected {model:?}"
        );
        let retry_count = self.queue.is_deferred(&self.key).await?;
        ensure!(
            retry_count == (!queue.is_empty()).then_some(model.retry_count),
            "the retry count is {retry_count:?}, expected {model:?}"
        );
        let timers = BTreeSet::from_iter(self.timers.durable_scheduled(APPLICATION));
        ensure!(
            timers == model.timers,
            "the timer store holds {timers:?}, expected {model:?}"
        );

        let retries = self.timers.durable_scheduled(TimerType::DeferredTimer);
        ensure!(
            queue.is_empty() || !retries.is_empty(),
            "the queue {queue:?} has no retry timer"
        );
        Ok(())
    }
}

impl Model {
    /// Applies `step`, which fired `trigger`. Returns what its handler call
    /// must see, and the state that must be committed.
    fn apply(
        &mut self,
        instants: &Instants,
        step: &Step,
        trigger: &Trigger,
        index: u32,
    ) -> (Seen, Option<u32>) {
        let head = self.queue.first().copied();
        if step.fires.is_some() {
            self.timers.remove(&trigger.time);
        }
        let (time, retried) = match (step.fires, head) {
            (Some(_), None) => (trigger.time, None),
            (None, Some(head)) => (head, Some(head)),
            // The timer joins the queue, or the retry timer finds none.
            (Some(_), Some(_)) => {
                self.queue.insert(trigger.time);
                return (Seen::default(), None);
            }
            (None, None) => return (Seen::default(), None),
        };

        let mut seen = Seen {
            ran: Some(time),
            ..Seen::default()
        };
        let mut kept = (self.queue.clone(), self.timers.clone());
        self.call(instants, retried, &step.calls);
        seen.listed.push(self.listed(retried));
        if step.commits {
            kept = (self.queue.clone(), self.timers.clone());
            self.call(instants, retried, &step.later);
            seen.listed.push(self.listed(retried));
        }

        let checkpoint = step.commits.then_some(2 * index);
        let last = 2 * index + u32::from(step.commits);
        if matches!(step.end, End::Rejects | End::Recovers(_)) {
            // A failed call discards what it held since its commit.
            (self.queue, self.timers) = kept;
        }
        let state = match step.end {
            End::Commits | End::Rejects => {
                self.queue.remove(&time);
                self.retry_count = 0;
                if matches!(step.end, End::Rejects) {
                    checkpoint
                } else {
                    Some(last)
                }
            }
            End::DequeueFails(op, _) => {
                if op != StoreOp::Remove {
                    self.queue.remove(&time);
                }
                Some(last)
            }
            End::SendFails => {
                self.retry_count = retried.map_or(0, |_| self.retry_count + 1);
                self.queue.insert(time);
                checkpoint
            }
            End::Abandons | End::Recovers(_) => {
                if retried.is_none() {
                    self.timers.insert(time);
                }
                checkpoint
            }
        };
        seen.applied = Some(matches!(
            step.end,
            End::Commits | End::Rejects | End::DequeueFails(..)
        ));
        (seen, state)
    }

    /// Makes `calls` in a dispatch that retries the entry at `retried`. The
    /// queue sees only the last call at each time.
    fn call(&mut self, instants: &Instants, retried: Option<CompactDateTime>, calls: &[Call]) {
        let mut unscheduled = BTreeSet::new();
        for call in calls {
            if let Call::Clear | Call::Replace(_) = call {
                self.timers.clear();
                self.queue.retain(|time| Some(*time) == retried);
            }
            match *call {
                Call::Schedule(index) | Call::Replace(index) => {
                    let time = instants[usize::from(index)];
                    self.timers.insert(time);
                    unscheduled.remove(&time);
                }
                Call::Unschedule(index) => {
                    let time = instants[usize::from(index)];
                    self.timers.remove(&time);
                    unscheduled.insert(time);
                }
                Call::Clear => {}
            }
        }
        self.queue
            .retain(|time| Some(*time) == retried || !unscheduled.contains(time));
    }

    /// The timers that the handler reads. A running timer is not one of them.
    fn listed(&self, retried: Option<CompactDateTime>) -> Vec<CompactDateTime> {
        let queued = self.queue.iter().filter(|time| Some(**time) != retried);
        BTreeSet::from_iter(queued.chain(&self.timers).copied())
            .into_iter()
            .collect()
    }
}

impl Script {
    /// Makes `calls`, and records the timers that the handler then reads.
    async fn change<C: EventContext>(&self, context: &C, calls: &[Call]) -> Result<(), TestError> {
        for call in calls {
            issue(context, &self.instants, *call)
                .await
                .map_err(terminal)?;
        }
        let listed = context.scheduled(APPLICATION).await.map_err(terminal)?;
        self.seen.lock().listed.push(listed);
        Ok(())
    }
}

impl FallibleHandler for Script {
    type Error = TestError;
    type Output = ();
    type Payload = Value;

    /// The trace has no message.
    fn on_message<C>(
        &self,
        _: C,
        _: ConsumerMessage<Value>,
        _: DemandType,
    ) -> impl Future<Output = Result<(), TestError>> + Send
    where
        C: EventContext<Payload = Value>,
    {
        ready(Err(TestError(ErrorCategory::Terminal)))
    }

    /// The trace has no excise.
    fn on_excise<C>(
        &self,
        _: C,
        _: ConsumerMessage<()>,
        _: DemandType,
    ) -> impl Future<Output = Result<(), TestError>> + Send
    where
        C: EventContext<Payload = Value>,
    {
        ready(Err(TestError(ErrorCategory::Terminal)))
    }

    async fn on_timer<C>(
        &self,
        context: C,
        trigger: Trigger,
        _: DemandType,
    ) -> Result<(), TestError>
    where
        C: EventContext<Payload = Value>,
    {
        self.seen.lock().ran = Some(trigger.time);
        let count = context
            .state(Registered::new(value_state::<JsonCodec>(COUNT)))
            .map_err(terminal)?;
        count.set(json!(2 * self.index)).await.map_err(terminal)?;
        self.change(&context, &self.step.calls).await?;
        if self.step.commits {
            context.commit().await.map_err(terminal)?;
            count
                .set(json!(2 * self.index + 1))
                .await
                .map_err(terminal)?;
            self.change(&context, &self.step.later).await?;
        }

        match self.step.end {
            End::SendFails => context
                .send(Topic::from("out"), "key", json!({ "tag": 0_u8 }))
                .map_err(terminal),
            End::Rejects => Err(TestError(ErrorCategory::Permanent)),
            End::Recovers(category) => {
                let lifecycle = context
                    .state(Registered::new(LifecycleAccess))
                    .map_err(terminal)?;
                lifecycle.give_to_recovery();
                Err(TestError(category))
            }
            End::Commits | End::Abandons | End::DequeueFails(..) => Ok(()),
        }
    }

    async fn after_commit<C>(&self, _: C, _: Result<(), TestError>)
    where
        C: EventContext<Payload = Value>,
    {
        self.seen.lock().applied = Some(true);
    }

    async fn after_abort<C>(&self, _: C, _: Result<(), TestError>)
    where
        C: EventContext<Payload = Value>,
    {
        self.seen.lock().applied = Some(false);
    }

    async fn shutdown(self) {}
}

fn terminal<E>(_: E) -> TestError {
    TestError(ErrorCategory::Terminal)
}

impl Arbitrary for Trace {
    fn arbitrary(g: &mut Gen) -> Self {
        let steps = 1 + usize::arbitrary(g) % 6;
        Self {
            queued: [(); TIMES].map(|()| bool::arbitrary(g)),
            steps: (0..steps).map(|_| Step::arbitrary(g)).collect(),
        }
    }

    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        let queued = self.queued;
        let steps = self.steps.shrink();
        Box::new(steps.map(move |steps| Self { queued, steps }))
    }
}

impl Arbitrary for Step {
    fn arbitrary(g: &mut Gen) -> Self {
        let mut calls = || -> Vec<Call> {
            let calls = usize::arbitrary(g) % 4;
            (0..calls).map(|_| Call::arbitrary(g)).collect()
        };
        let (calls, later) = (calls(), calls());
        Self {
            fires: (u8::arbitrary(g) % 3 == 0).then(|| u8::arbitrary(g) % TIMES as u8),
            calls,
            commits: bool::arbitrary(g),
            later,
            end: End::arbitrary(g),
        }
    }

    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        let step = self.clone();
        let calls = (self.calls.clone(), self.commits, self.later.clone()).shrink();
        Box::new(calls.map(move |(calls, commits, later)| Self {
            calls,
            commits,
            later,
            ..step.clone()
        }))
    }
}

impl Arbitrary for End {
    fn arbitrary(g: &mut Gen) -> Self {
        match u8::arbitrary(g) % 7 {
            0 => Self::SendFails,
            1 => Self::Rejects,
            2 => Self::Abandons,
            3 => Self::Recovers(ErrorCategory::Transient),
            4 => Self::Recovers(ErrorCategory::Permanent),
            5 => {
                let ops = [StoreOp::Remove, StoreOp::GetNext];
                Self::DequeueFails(ops[usize::arbitrary(g) % 2], FaultKind::arbitrary(g))
            }
            _ => Self::Commits,
        }
    }
}
