//! The order in which the fold pulls the records of a run and calls them.

use std::future::{Future, ready};
use std::sync::Arc;

use color_eyre::eyre::{Result, ensure};
use parking_lot::Mutex;
use quickcheck::{Arbitrary, Gen, QuickCheck};
use serde_json::Value;
use thiserror::Error;
use uuid::Uuid;

use crate::batch::{AttemptError, CallDiscarded, discard_call, run_call};
use crate::consumer::DemandType;
use crate::consumer::event_context::EventContext;
use crate::consumer::message::{ConsumerMessage, ConsumerMessageValue, ConsumerRecord};
use crate::consumer::middleware::deduplication::{
    DeduplicationHandler, DeduplicationStore, MemoryDeduplicationStore,
};
use crate::consumer::middleware::run::{
    CallHandler, Cut, RunHandler, RunOutcome, RunSource, SplitCause, Stop,
};
use crate::consumer::middleware::tests::test_support::{
    MockEventContext, create_test_message_from, paused,
};
use crate::consumer::middleware::{
    ClassifyError, ErrorCategory, FallibleHandler, Settlement, SettlementHandler,
};
use crate::state::tests::support::UnavailableState;
use crate::timers::Trigger;
use crate::{Key, Offset};

/// What happens at one record of a run. A step that cuts a run before its
/// record, or that repeats an earlier id, acts as `Pass` at the head.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Step {
    /// The call settles its event.
    Pass,
    /// The call fails, and the leaf discards it.
    Discarded,
    /// The call fails, and the leaf keeps its work.
    Kept,
    /// The call returns an output that does not settle its event.
    Unsettled,
    /// The call fails with a terminal error.
    Terminal,
    /// The partition drains after the call before this record returns.
    DrainBefore,
    /// The partition drains while the source gives this record.
    DrainAfter,
    /// The dedup store holds the id of this record.
    Seen,
    /// This record has the dedup id of the record before it.
    Repeat,
}

/// One event of a run, in the order that the source and the calls see it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Event {
    /// The source gave the later record at this index.
    Next(usize),
    /// The call of the record at this index started.
    Call(usize),
    /// The call of the record at this index returned.
    Return(usize),
    /// The fold asked the leaf to discard the call at this index.
    Discard(usize),
    /// The fold ended the attempt of this count of calls.
    End(usize),
}

/// How a run ended, without its source and outputs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Shape {
    Split(SplitCause, usize),
    Rerun(usize),
    Abandoned(usize),
    Ended(usize, Option<Stopped>),
}

/// Why a run that ended stopped before its source did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stopped {
    Cut(Cut),
    Failed,
}

/// A generated run: the step of each record, and the count of ids that the
/// source knows before the run.
#[derive(Clone, Debug)]
struct Case {
    steps: Vec<Step>,
    known: usize,
}

/// The state that the source and the calls share.
#[derive(Default)]
struct Shared {
    log: Vec<Event>,
    draining: bool,
    /// The index of the call that started last.
    last: usize,
}

/// A source over the records of a case. It logs each record that it gives.
struct Source {
    steps: Arc<[Step]>,
    records: Vec<ConsumerRecord<Value>>,
    ids: Vec<Uuid>,
    known: usize,
    given: usize,
    key: Key,
    shared: Arc<Mutex<Shared>>,
}

/// A call handler that logs each call, and returns the result of its step.
struct Calls {
    steps: Arc<[Step]>,
    shared: Arc<Mutex<Shared>>,
}

/// The output of a call: whether it settles its event.
struct Settles(bool);

/// The error of a failed call.
#[derive(Debug, Error)]
#[error("the test call failed {0:?}")]
struct Fault(ErrorCategory);

impl Arbitrary for Case {
    fn arbitrary(g: &mut Gen) -> Self {
        let choices = [
            Step::Pass,
            Step::Pass,
            Step::Pass,
            Step::Pass,
            Step::Discarded,
            Step::Kept,
            Step::Unsettled,
            Step::Terminal,
            Step::DrainBefore,
            Step::DrainAfter,
            Step::Seen,
            Step::Repeat,
        ];
        let length = 1 + usize::arbitrary(g) % 8;
        let steps = (0..length)
            .map(|_| *g.choose(&choices).unwrap_or(&Step::Pass))
            .collect();
        let known = 1 + usize::arbitrary(g) % length;
        Self { steps, known }
    }

    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        let known = self.known;
        let shorter = (1..self.steps.len())
            .rev()
            .map(move |length| (length, known));
        let fewer = (1..known).map(|known| (usize::MAX, known));
        let steps = self.steps.clone();
        Box::new(shorter.chain(fewer).map(move |(length, known)| {
            let steps: Vec<_> = steps.iter().copied().take(length).collect();
            let known = known.min(steps.len());
            Self { steps, known }
        }))
    }
}

impl Case {
    /// The dedup id of each record. A repeat takes the id of the record
    /// before it.
    fn ids(&self) -> Vec<Uuid> {
        let mut ids: Vec<Uuid> = Vec::with_capacity(self.steps.len());
        for (index, &step) in self.steps.iter().enumerate() {
            let id = match ids.last() {
                Some(&last) if step == Step::Repeat => last,
                _ => Uuid::from_u128(index as u128 + 1),
            };
            ids.push(id);
        }
        ids
    }

    /// The ids that the dedup store holds.
    fn seen(&self) -> Vec<Uuid> {
        let ids = self.ids();
        let steps = self.steps.iter();
        let seen = steps.zip(ids).filter(|&(&step, _)| step == Step::Seen);
        seen.map(|(_, id)| id).collect()
    }
}

impl Calls {
    /// Logs the start of the call of the record at `index`.
    fn started(&self, index: usize) {
        let mut shared = self.shared.lock();
        shared.log.push(Event::Call(index));
        shared.last = index;
    }
}

impl RunSource for Source {
    type Payload = Value;

    fn key(&self) -> &Key {
        &self.key
    }

    fn limit(&self) -> usize {
        self.steps.len()
    }

    fn demand(&self, _call: usize) -> DemandType {
        DemandType::Normal
    }

    fn offset(&self, call: usize) -> Offset {
        call as Offset
    }

    fn known_ids(&self) -> impl Iterator<Item = Uuid> + Send + '_ {
        self.ids[..self.known].iter().copied()
    }

    fn draining(&self) -> bool {
        self.shared.lock().draining
    }

    fn head(&self) -> (ConsumerRecord<Value>, Uuid) {
        (self.records[0].clone(), self.ids[0])
    }

    fn next(&mut self) -> impl Future<Output = Option<(ConsumerRecord<Value>, Uuid)>> + Send {
        let index = self.given;
        let next = self.records.get(index).cloned().map(|record| {
            self.given += 1;
            let mut shared = self.shared.lock();
            shared.log.push(Event::Next(index));
            shared.draining |= self.steps[index] == Step::DrainAfter;
            (record, self.ids[index])
        });
        ready(next)
    }
}

impl FallibleHandler for Calls {
    type Error = Fault;
    type Output = Settles;
    type Payload = Value;

    fn on_message<C>(
        &self,
        _context: C,
        _message: ConsumerMessage<Value>,
        _demand_type: DemandType,
    ) -> impl Future<Output = Result<Settles, Fault>> + Send
    where
        C: EventContext<Payload = Value>,
    {
        ready(Err(Fault(ErrorCategory::Permanent)))
    }

    fn on_excise<C>(
        &self,
        _context: C,
        _message: ConsumerMessage<()>,
        _demand_type: DemandType,
    ) -> impl Future<Output = Result<Settles, Fault>> + Send
    where
        C: EventContext<Payload = Value>,
    {
        ready(Err(Fault(ErrorCategory::Permanent)))
    }

    fn on_timer<C>(
        &self,
        _context: C,
        _trigger: Trigger,
        _demand_type: DemandType,
    ) -> impl Future<Output = Result<Settles, Fault>> + Send
    where
        C: EventContext<Payload = Value>,
    {
        ready(Err(Fault(ErrorCategory::Permanent)))
    }

    async fn shutdown(self) {}
}

impl SettlementHandler for Calls {
    fn settlement(result: Result<&Settles, &Fault>) -> Settlement {
        match result {
            Ok(Settles(false)) => Settlement::Bypassed,
            Ok(Settles(true)) | Err(_) => Settlement::Final,
        }
    }
}

/// Each call goes through the leaf's call step, so the leaf can discard it.
impl CallHandler for Calls {
    async fn call<C>(
        &self,
        context: C,
        record: ConsumerRecord<Value>,
        _demand: DemandType,
    ) -> Result<Settles, Fault>
    where
        C: EventContext<Payload = Value>,
    {
        let index = usize::try_from(record.offset()).map_err(|_| Fault(ErrorCategory::Terminal))?;
        self.started(index);
        let result = match self.steps[index] {
            Step::Discarded | Step::Kept => Err(Fault(ErrorCategory::Transient)),
            Step::Terminal => Err(Fault(ErrorCategory::Terminal)),
            Step::Unsettled => Ok(Settles(false)),
            Step::Pass | Step::DrainBefore | Step::DrainAfter | Step::Seen | Step::Repeat => {
                Ok(Settles(true))
            }
        };
        let called = run_call(&(), &(), context, |_| ready(result)).await;

        let mut shared = self.shared.lock();
        shared.log.push(Event::Return(index));
        shared.draining |= self.steps.get(index + 1) == Some(&Step::DrainBefore);
        match called {
            Ok(flushed) => Ok(flushed.into_parts().0),
            Err(AttemptError::Handler(fault)) => Err(fault),
            Err(AttemptError::Phase { .. }) => Err(Fault(ErrorCategory::Terminal)),
        }
    }

    fn end<C, R>(
        &self,
        _context: C,
        _run: &R,
        ran: usize,
        first: Settles,
    ) -> impl Future<Output = Result<Settles, Fault>> + Send
    where
        C: EventContext<Payload = Value>,
        R: RunSource,
    {
        self.shared.lock().log.push(Event::End(ran));
        ready(Ok(first))
    }

    async fn discard<C>(&self, context: C) -> Option<CallDiscarded>
    where
        C: EventContext<Payload = Value>,
    {
        let index = {
            let mut shared = self.shared.lock();
            let index = shared.last;
            shared.log.push(Event::Discard(index));
            index
        };
        match self.steps[index] {
            Step::Discarded => discard_call(&context).await,
            _ => None,
        }
    }

    async fn abort<C>(&self, _context: C)
    where
        C: EventContext<Payload = Value>,
    {
    }

    fn clear<C: EventContext>(&self, _context: &C) {}
}

impl ClassifyError for Fault {
    fn classify_error(&self) -> ErrorCategory {
        self.0
    }
}

/// The fold pulls a later record only after the call before it returned an
/// output that settles its event, and it pulls no record after the run
/// stops. A cut before the pull, a cut after the pull, a failed call, and an
/// output that does not settle each stop the run where the model says. The
/// fold reads the dedup store for each id that the wave did not read, and
/// cuts the run before a seen or repeated id.
#[test]
fn prop_fold_pulls_after_each_settled_call() {
    let property = |case: Case| paused(fold(case));
    QuickCheck::new().quickcheck(property as fn(Case) -> Result<()>);
}

/// Runs `case` through the fold, and checks its log and its outcome against
/// the model.
async fn fold(case: Case) -> Result<()> {
    let steps: Arc<[Step]> = Arc::from(case.steps.as_slice());
    let shared = Arc::new(Mutex::new(Shared::default()));
    let key: Key = Arc::from("key");
    let records = (0..steps.len())
        .map(|index| {
            let value = ConsumerMessageValue {
                key: key.clone(),
                offset: index as Offset,
                ..ConsumerMessageValue::default()
            };
            create_test_message_from(value).map(ConsumerRecord::Message)
        })
        .collect::<Result<_>>()?;
    let source = Source {
        steps: Arc::clone(&steps),
        records,
        ids: case.ids(),
        known: case.known,
        given: 1,
        key,
        shared: Arc::clone(&shared),
    };
    let store = MemoryDeduplicationStore::new();
    for id in case.seen() {
        store.insert(id).await?;
    }
    let handler = DeduplicationHandler {
        inner: Calls {
            steps,
            shared: Arc::clone(&shared),
        },
        store,
    };

    let context = MockEventContext::new().with_session(UnavailableState::new());
    let shape = match handler.on_run(context, source).await {
        RunOutcome::Ended { outputs, stop, .. } => {
            let stopped = stop.map(|stop| match stop {
                Stop::Cut(cut) => Stopped::Cut(cut),
                Stop::Failed(..) => Stopped::Failed,
            });
            Shape::Ended(outputs.rest.len() + 1, stopped)
        }
        RunOutcome::Split { cause, results, .. } => Shape::Split(cause, results.len()),
        RunOutcome::Rerun { results, .. } => Shape::Rerun(results.len()),
        RunOutcome::Abandoned { results, .. } => Shape::Abandoned(results.len()),
    };
    let log = shared.lock().log.clone();
    let (model_log, model_shape) = model(&case);
    ensure!(log == model_log, "log {log:?}, model {model_log:?}");
    ensure!(shape == model_shape, "end {shape:?}, model {model_shape:?}");
    Ok(())
}

/// The log and the outcome of `case`, by the rules of the fold.
fn model(case: &Case) -> (Vec<Event>, Shape) {
    let (ids, seen) = (case.ids(), case.seen());
    if ids[..case.known].iter().any(|id| seen.contains(id)) {
        return (Vec::new(), Shape::Split(SplitCause::Dedup, 0));
    }
    let mut log = vec![Event::Call(0), Event::Return(0)];
    match case.steps[0] {
        Step::Discarded | Step::Kept => return (log, Shape::Split(SplitCause::CallFailed, 1)),
        Step::Unsettled => return (log, Shape::Split(SplitCause::Bypassed, 1)),
        Step::Terminal => return (log, Shape::Abandoned(1)),
        Step::Pass | Step::DrainBefore | Step::DrainAfter | Step::Seen | Step::Repeat => {}
    }

    for (index, &step) in case.steps.iter().enumerate().skip(1) {
        let cut = if step == Step::DrainBefore {
            Some(Cut::Draining)
        } else {
            log.push(Event::Next(index));
            if step == Step::DrainAfter {
                Some(Cut::Draining)
            } else if index >= case.known && seen.contains(&ids[index]) {
                Some(Cut::Dedup)
            } else if ids[..index].contains(&ids[index]) {
                Some(Cut::Repeated)
            } else {
                None
            }
        };
        if let Some(cut) = cut {
            log.push(Event::End(index));
            return (log, Shape::Ended(index, Some(Stopped::Cut(cut))));
        }
        log.extend([Event::Call(index), Event::Return(index)]);
        match step {
            Step::Discarded => {
                log.extend([Event::Discard(index), Event::End(index)]);
                return (log, Shape::Ended(index, Some(Stopped::Failed)));
            }
            Step::Kept => {
                log.push(Event::Discard(index));
                return (log, Shape::Rerun(index + 1));
            }
            Step::Unsettled => return (log, Shape::Rerun(index + 1)),
            Step::Terminal => return (log, Shape::Abandoned(index + 1)),
            Step::Pass | Step::DrainBefore | Step::DrainAfter | Step::Seen | Step::Repeat => {}
        }
    }
    let ran = case.steps.len();
    log.push(Event::End(ran));
    (log, Shape::Ended(ran, None))
}
