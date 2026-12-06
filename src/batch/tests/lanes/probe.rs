//! The probe batch of the lane tests: a `Merge` object that logs each call,
//! and checks the two-phase order at each flush of a prepared object.

use crate::batch::{AsyncFactory, Batch, Factory, Merge, Signal};
use crate::error::{ClassifyError, ErrorCategory};
use crate::state::session::StageVote;
use crate::state::tests::support::UnavailableState;
use parking_lot::Mutex;
use serde_json::Value;
use std::future::ready;
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;
use tokio::sync::Notify;
use tokio::task::yield_now;
use tokio::time::sleep;

/// The time of a late group's `abort`: longer than the clock of any flight.
const ABORT: Duration = Duration::from_secs(5);

tokio::task_local! {
    /// Set while a handler runs, so a factory can tell the open of an
    /// attempt's object from the open of a lane's group.
    pub(super) static HANDLER: ();
}

/// The script of one definition.
#[derive(Clone, Copy, Debug)]
pub(super) struct Script {
    /// Whether each object prepares.
    pub(super) prepares: bool,
    /// The record count at which an object asks for a flush.
    pub(super) threshold: usize,
    /// The step at which each group object fails.
    pub(super) fails: Option<Step>,
    /// Whether each group step returns only after its signal fired, and each
    /// group `abort` outlasts the clock of its flight.
    pub(super) late: bool,
    /// The linger of the definition.
    pub(super) linger: Duration,
}

/// A step of an object. Only an async factory runs `Open`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Step {
    Open,
    PreFlush,
    Flush,
}

/// One call on an object, or its end.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Call {
    Made,
    Merged,
    PreFlush(bool),
    Flush(bool),
    Abort,
    PostFlush,
    Dropped,
}

/// One logged call, with the object as it was at the call.
#[derive(Clone, Debug)]
pub(super) struct Entry {
    pub(super) object: usize,
    pub(super) def: usize,
    pub(super) call: Call,
    /// The records of the object at the call.
    pub(super) records: Vec<usize>,
    /// The objects that merged into the object before the call.
    pub(super) members: Vec<usize>,
}

/// The calls on every probe object, and the stage of every attempt.
#[derive(Clone, Default)]
pub(super) struct Trace {
    state: Arc<Mutex<State>>,
    /// Wakes when a probe sees a broken rule.
    violated: Arc<Notify>,
}

#[derive(Default)]
struct State {
    objects: usize,
    entries: Vec<Entry>,
    stages: Vec<Option<(UnavailableState<Value>, StageVote)>>,
    violations: Vec<String>,
}

/// A probe object: the records of the attempts whose work it holds.
pub(super) struct Work {
    id: usize,
    def: usize,
    script: Script,
    trace: Trace,
    records: Vec<usize>,
    members: Vec<usize>,
    poison: bool,
    prepared: bool,
}

/// The factory of a definition whose objects it makes at once.
#[derive(Clone)]
pub(super) struct Make {
    pub(super) def: usize,
    pub(super) script: Script,
    pub(super) trace: Trace,
}

/// The factory of a definition that opens its objects.
#[derive(Clone)]
pub(super) struct Open(pub(super) Make);

impl Trace {
    /// Adds the stage of attempt `attempt`.
    pub(super) fn stage(&self, attempt: usize, session: UnavailableState<Value>, vote: StageVote) {
        let stages = &mut self.state.lock().stages;
        if stages.len() <= attempt {
            stages.resize_with(attempt + 1, || None);
        }
        stages[attempt] = Some((session, vote));
    }

    /// Every logged call, in order.
    pub(super) fn entries(&self) -> Vec<Entry> {
        self.state.lock().entries.clone()
    }

    /// Every broken rule that a probe saw.
    pub(super) fn violations(&self) -> Vec<String> {
        self.state.lock().violations.clone()
    }

    /// Waits until a probe sees a broken rule.
    pub(super) async fn violated(&self) {
        self.violated.notified().await;
    }

    fn violate(&self, violation: String) {
        self.state.lock().violations.push(violation);
        self.violated.notify_one();
    }

    fn push(&self, work: &Work, call: Call) {
        let entry = work.entry(call);
        self.state.lock().entries.push(entry);
    }
}

impl Work {
    /// Adds the record of `attempt`.
    pub(super) fn hold(&mut self, attempt: usize, poison: bool) {
        self.records.push(attempt);
        self.poison |= poison;
    }

    fn entry(&self, call: Call) -> Entry {
        Entry {
            object: self.id,
            def: self.def,
            call,
            records: self.records.clone(),
            members: self.members.clone(),
        }
    }

    /// Whether a lane's group holds this object.
    fn group(&self) -> bool {
        !self.members.is_empty()
    }

    /// The scripted result of `step`. A poisoned record fails every step,
    /// and a group fails at its scripted step.
    fn result(&self, step: Step) -> Result<(), ProbeError> {
        let fails = self.poison || (self.group() && self.script.fails == Some(step));
        if fails { Err(ProbeError) } else { Ok(()) }
    }

    /// Checks that the stage of each attempt whose work a prepared object
    /// holds voted `Ready` before the object flushes.
    fn check_order(&self) {
        let unsealed = {
            let state = self.trace.state.lock();
            self.records.iter().copied().find(|&attempt| {
                state
                    .stages
                    .get(attempt)
                    .and_then(Option::as_ref)
                    .is_none_or(|(session, vote)| !session.sealed() || *vote != StageVote::Ready)
            })
        };
        if let Some(attempt) = unsealed {
            self.trace.violate(format!(
                "object {} flushed before the stage of attempt {attempt} voted Ready",
                self.id
            ));
        }
    }
}

impl Make {
    /// The factory of definition `def`, whose objects follow `script` and
    /// log to `trace`.
    pub(super) fn new(def: usize, script: Script, trace: &Trace) -> Self {
        Self {
            def,
            script,
            trace: trace.clone(),
        }
    }
}

impl Batch for Work {
    type Error = ProbeError;

    async fn flush(&mut self, signal: Signal<'_>) -> Result<(), ProbeError> {
        if self.prepared {
            self.check_order();
        } else if self.script.prepares {
            let violation = format!("object {} flushed without its prepare", self.id);
            self.trace.violate(violation);
        }
        let late = self.group() && self.script.late;
        let result = self.result(Step::Flush);
        step(late.then_some(signal)).await;
        self.trace.push(self, Call::Flush(result.is_ok()));
        result
    }

    fn should_flush(&self) -> bool {
        self.records.len() >= self.script.threshold
    }

    fn pre_flush(
        &mut self,
        signal: Signal<'_>,
    ) -> Option<impl Future<Output = Result<(), ProbeError>> + Send> {
        self.script.prepares.then(|| {
            self.prepared = true;
            let late = self.group() && self.script.late;
            let result = self.result(Step::PreFlush);
            let (trace, entry) = (
                self.trace.clone(),
                self.entry(Call::PreFlush(result.is_ok())),
            );
            async move {
                step(late.then_some(signal)).await;
                trace.state.lock().entries.push(entry);
                result
            }
        })
    }

    fn post_flush(self) -> impl Future<Output = Result<(), ProbeError>> + Send {
        self.trace.push(&self, Call::PostFlush);
        ready(Ok(()))
    }

    fn abort(self) -> impl Future<Output = Result<(), ProbeError>> + Send {
        self.trace.push(&self, Call::Abort);
        let late = self.group() && self.script.late;
        async move {
            if late {
                sleep(ABORT).await;
            }
            drop(self);
            Ok(())
        }
    }
}

impl Merge for Work {
    /// Checks that the lane merges no member into a group of two or more
    /// members whose `should_flush` holds.
    fn merge(&mut self, other: &Self) {
        if self.members.len() >= 2 && self.should_flush() {
            self.trace
                .violate(format!("object {} merged after should_flush", self.id));
        }
        self.records.extend_from_slice(&other.records);
        self.members.push(other.id);
        self.poison |= other.poison;
        self.trace.push(self, Call::Merged);
    }
}

impl Drop for Work {
    fn drop(&mut self) {
        self.trace.push(self, Call::Dropped);
    }
}

impl Factory for Make {
    type Batch = Work;

    fn make(&self) -> Work {
        let id = {
            let mut state = self.trace.state.lock();
            state.objects += 1;
            state.objects
        };
        let work = Work {
            id,
            def: self.def,
            script: self.script,
            trace: self.trace.clone(),
            records: Vec::new(),
            members: Vec::new(),
            poison: false,
            prepared: false,
        };
        self.trace.push(&work, Call::Made);
        work
    }
}

impl AsyncFactory for Open {
    type Batch = Work;

    /// Fails the open of a group after one step when the script says so.
    async fn open(&self) -> Result<Work, ProbeError> {
        let group = HANDLER.try_with(|()| ()).is_err();
        if group && self.0.script.fails == Some(Step::Open) {
            sleep(Duration::from_millis(50)).await;
            return Err(ProbeError);
        }
        yield_now().await;
        Ok(self.0.make())
    }
}

/// Yields once, and waits for the signal of a late step.
async fn step(late: Option<Signal<'_>>) {
    yield_now().await;
    if let Some(signal) = late {
        signal.on_cancel().await;
    }
}

/// A scripted failure of a probe step.
#[derive(Debug, Error)]
#[error("lane probe step failed")]
pub(super) struct ProbeError;

impl ClassifyError for ProbeError {
    fn classify_error(&self) -> ErrorCategory {
        ErrorCategory::Transient
    }
}
