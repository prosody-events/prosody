//! The source, the calls, and the dedup store of the fold property. Each
//! logs what the fold asks of it.

use std::future::{Future, ready};
use std::sync::Arc;

use parking_lot::Mutex;
use serde_json::Value;
use thiserror::Error;
use tokio::sync::oneshot;
use tokio::task::{spawn, yield_now};
use uuid::Uuid;

use crate::batch::{AttemptError, CallDiscarded, discard_call, run_call};
use crate::consumer::DemandType;
use crate::consumer::event_context::EventContext;
use crate::consumer::message::{ConsumerMessage, ConsumerRecord};
use crate::consumer::middleware::deduplication::DeduplicationStore;
use crate::consumer::middleware::run::{CallHandler, RunSource};
use crate::consumer::middleware::{
    ClassifyError, ErrorCategory, FallibleHandler, Settlement, SettlementHandler,
};
use crate::state::tests::support::UnavailableState;
use crate::timers::Trigger;
use crate::{Key, Offset};

/// What happens at one record of a run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Step {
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
    /// The partition drains after the call before this record returns. At
    /// the head, it acts as `Pass`.
    DrainBefore,
    /// The partition drains while the source gives this record. At the head,
    /// it acts as `Pass`.
    DrainAfter,
    /// The partition drains during the read of the id of this record, before
    /// the read returns a miss. A read in the wave drains before the head's
    /// call.
    DrainInRead,
    /// The partition drains while the fold waits for the session gate at the
    /// call transition before this record. At the head, it acts as `Pass`.
    DrainInTransition,
    /// The dedup store holds the id of this record.
    Seen,
    /// The read of the id of this record fails.
    Unreadable,
    /// This record has the dedup id of the record before it. At the head, it
    /// acts as `Pass`.
    Repeat,
}

/// One event of a run, in the order that the source, the store, and the
/// calls see it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Event {
    /// The fold read the dedup store for this id.
    Read(Uuid),
    /// The source gave the later record at this index.
    Next(usize),
    /// The call of the record at this index started with this id.
    Call(usize, Uuid),
    /// The call of the record at this index returned.
    Return(usize),
    /// The fold asked the leaf to discard the call at this index.
    Discard(usize),
    /// The fold ended the attempt of this count of calls.
    End(usize),
}

/// The state that the source, the store, and the calls share.
#[derive(Default)]
pub(super) struct Shared {
    pub(super) log: Vec<Event>,
    pub(super) draining: bool,
    /// The index of the call that started last.
    last: usize,
}

/// A source over the records of a case. It logs each record that it gives.
/// Before it gives a `DrainInTransition` record, a task holds the session
/// gate of `state`, so the fold waits for the gate at its call transition.
pub(super) struct Source {
    pub(super) steps: Arc<[Step]>,
    pub(super) records: Vec<ConsumerRecord<Value>>,
    pub(super) ids: Vec<Uuid>,
    /// The count of later ids that the source knows.
    pub(super) known: usize,
    pub(super) given: usize,
    pub(super) key: Key,
    pub(super) state: UnavailableState<Value>,
    pub(super) shared: Arc<Mutex<Shared>>,
}

/// A dedup store that logs each read when the fold asks for it. It holds
/// the `seen` ids, and fails each read of an `unreadable` id. A read of an
/// id in `drains` yields, and then drains the partition before it returns.
#[derive(Clone)]
pub(super) struct Reads {
    pub(super) seen: Arc<[Uuid]>,
    pub(super) unreadable: Arc<[Uuid]>,
    pub(super) drains: Arc<[Uuid]>,
    pub(super) shared: Arc<Mutex<Shared>>,
}

/// A call handler that logs each call, and returns the result of its step.
pub(super) struct Calls {
    pub(super) steps: Arc<[Step]>,
    pub(super) shared: Arc<Mutex<Shared>>,
}

/// The output of a call: whether it settles its event.
pub(super) struct Settles(bool);

/// The error of a failed call or a failed read.
#[derive(Debug, Error)]
#[error("the test call failed {0:?}")]
pub(super) struct Fault(ErrorCategory);

impl Calls {
    /// Logs the start of the call of the record at `index`, with `id`.
    fn started(&self, index: usize, id: Uuid) {
        let mut shared = self.shared.lock();
        shared.log.push(Event::Call(index, id));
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
        self.ids[1..=self.known].iter().copied()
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
        let held = self.steps.get(index) == Some(&Step::DrainInTransition);
        let held = held.then(|| (self.state.clone(), Arc::clone(&self.shared)));
        async move {
            if let Some((state, shared)) = held {
                hold(state, shared).await?;
            }
            next
        }
    }
}

/// The store logs a read when the fold calls `exists`, before any poll. So
/// the wave logs its reads in the order of its ids.
impl DeduplicationStore for Reads {
    type Error = Fault;

    fn exists(&self, id: Uuid) -> impl Future<Output = Result<bool, Fault>> + Send {
        self.shared.lock().log.push(Event::Read(id));
        let result = if self.unreadable.contains(&id) {
            Err(Fault(ErrorCategory::Transient))
        } else {
            Ok(self.seen.contains(&id))
        };
        let drains = self.drains.contains(&id);
        let shared = Arc::clone(&self.shared);
        async move {
            if drains {
                yield_now().await;
                shared.lock().draining = true;
            }
            result
        }
    }

    fn insert(&self, _id: Uuid) -> impl Future<Output = Result<(), Fault>> + Send {
        ready(Err(Fault(ErrorCategory::Permanent)))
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
        id: Uuid,
        _demand: DemandType,
    ) -> Result<Settles, Fault>
    where
        C: EventContext<Payload = Value>,
    {
        let index = usize::try_from(record.offset()).map_err(|_| Fault(ErrorCategory::Terminal))?;
        self.started(index, id);
        let result = match self.steps[index] {
            Step::Discarded | Step::Kept => Err(Fault(ErrorCategory::Transient)),
            Step::Terminal => Err(Fault(ErrorCategory::Terminal)),
            Step::Unsettled => Ok(Settles(false)),
            Step::Pass
            | Step::DrainBefore
            | Step::DrainAfter
            | Step::DrainInRead
            | Step::DrainInTransition
            | Step::Seen
            | Step::Unreadable
            | Step::Repeat => Ok(Settles(true)),
        };
        let called = run_call(&(), &(), context, id, |_| ready(result)).await;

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

/// Holds the session gate of `state` on a task, and returns once the task
/// holds it. The task yields, so the fold reaches its call transition and
/// waits for the gate. Then the task drains the partition and releases the
/// gate. Returns `None` when the task stopped before it held the gate.
async fn hold(state: UnavailableState<Value>, shared: Arc<Mutex<Shared>>) -> Option<()> {
    let (held_tx, held_rx) = oneshot::channel();
    spawn(async move {
        let permit = state.gate().lock().await;
        if held_tx.send(()).is_ok() {
            yield_now().await;
            shared.lock().draining = true;
        }
        drop(permit);
    });
    held_rx.await.ok()
}

impl ClassifyError for Fault {
    fn classify_error(&self) -> ErrorCategory {
        self.0
    }
}
