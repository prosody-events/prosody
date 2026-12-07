//! The scripted batch object that the batch, lane, and middleware tests share.
//!
//! A probe holds the records of the attempts whose work it took, and logs each
//! call with them. A step fails when a record that the object holds fails that
//! step. A group object also fails or waits as its definition says.

use crate::batch::{AsyncFactory, Batch, Factory, Merge, Signal};
use crate::error::{ClassifyError, ErrorCategory};
use crate::state::session::StageVote;
use crate::state::tests::support::UnavailableState;
use parking_lot::Mutex;
use quickcheck::{Arbitrary, Gen};
use serde_json::Value;
use std::future::ready;
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;
use tokio::sync::Notify;
use tokio::task::yield_now;
use tokio::time::sleep;

/// A definition whose objects never prepare, never ask for a flush, and
/// never fail as a group.
pub(crate) const PLAIN: Script = Script {
    prepares: false,
    threshold: usize::MAX,
    fails: None,
    late: false,
};

/// The categories that a scripted failure can have.
pub(crate) const CATEGORIES: [ErrorCategory; 3] = [
    ErrorCategory::Transient,
    ErrorCategory::Permanent,
    ErrorCategory::Terminal,
];

/// The time of a late group's `abort`: longer than the clock of any flight.
const ABORT: Duration = Duration::from_secs(5);

tokio::task_local! {
    /// Set while a handler runs, so a factory can tell the open of an
    /// attempt's object from the open of a lane's group.
    pub(crate) static HANDLER: ();
}

/// The script of one definition.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Script {
    /// Whether each object prepares.
    pub(crate) prepares: bool,
    /// The record count at which an object asks for a flush.
    pub(crate) threshold: usize,
    /// The step at which each group object fails.
    pub(crate) fails: Option<Step>,
    /// Whether each group step returns only after its signal fired, and each
    /// group `abort` outlasts the clock of its flight.
    pub(crate) late: bool,
}

/// What a record does to each object that holds it: the failure of its
/// prepare and of its flush, and whether those steps return only after the
/// cancel signal fired. `None` is success.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Fault {
    pub(crate) prepare: Option<ErrorCategory>,
    pub(crate) flush: Option<ErrorCategory>,
    pub(crate) late: bool,
}

/// A step of an object. Only an async factory runs `Open`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Step {
    Open,
    PreFlush,
    Flush,
}

/// One call on an object, or its end.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Call {
    Made,
    Merged,
    PreFlush,
    Flush,
    Abort,
    PostFlush,
    Dropped,
}

/// One logged call, with the object as it was at the call. The log keeps the
/// entries in the order in which the calls began.
#[derive(Clone, Debug)]
pub(crate) struct Entry {
    pub(crate) object: usize,
    pub(crate) def: usize,
    pub(crate) call: Call,
    /// Whether a step returned `Ok`. `None` for a step that has not
    /// returned, and for each other call.
    pub(crate) ok: Option<bool>,
    /// The records of the object at the call.
    pub(crate) records: Vec<usize>,
    /// The objects that merged into the object before the call.
    pub(crate) members: Vec<usize>,
}

/// The calls on every probe object, the stage of each attempt, and each
/// broken rule that a probe saw.
#[derive(Clone, Default)]
pub(crate) struct Log {
    state: Arc<Mutex<State>>,
    /// Wakes each wait at each change of the state.
    changed: Arc<Notify>,
}

#[derive(Default)]
struct State {
    objects: usize,
    entries: Vec<Entry>,
    stages: Vec<Option<(UnavailableState<Value>, StageVote)>>,
    violations: Vec<String>,
}

/// A probe object: the records of the attempts whose work it holds.
pub(crate) struct Probe {
    id: usize,
    def: usize,
    script: Script,
    log: Log,
    records: Vec<usize>,
    members: Vec<usize>,
    /// The faults of every held record together.
    fault: Fault,
    prepared: bool,
}

/// The factory of a definition whose objects it makes at once.
#[derive(Clone)]
pub(crate) struct Make {
    pub(crate) def: usize,
    pub(crate) script: Script,
    log: Log,
}

/// The factory of a definition that opens its objects.
#[derive(Clone)]
pub(crate) struct Open(pub(crate) Make);

/// A scripted failure, with its category.
#[derive(Clone, Copy, Debug, Error)]
#[error("probe step failed ({0:?})")]
pub(crate) struct ProbeError(pub(crate) ErrorCategory);

impl Fault {
    /// The fault of an object that holds the records of `self` and `other`.
    /// Each step fails with the more severe category.
    fn with(self, other: Self) -> Self {
        Self {
            prepare: worst(self.prepare, other.prepare),
            flush: worst(self.flush, other.flush),
            late: self.late || other.late,
        }
    }
}

impl Arbitrary for Fault {
    fn arbitrary(g: &mut Gen) -> Self {
        Self {
            prepare: outcome(g),
            flush: outcome(g),
            late: u8::arbitrary(g) % 4 == 0,
        }
    }
}

impl Entry {
    /// Whether the entry is a flush that returned `Ok`.
    pub(crate) fn landed(&self) -> bool {
        self.call == Call::Flush && self.ok == Some(true)
    }
}

impl Log {
    /// Adds the stage of attempt `attempt`.
    pub(crate) fn stage(&self, attempt: usize, session: UnavailableState<Value>, vote: StageVote) {
        let stages = &mut self.state.lock().stages;
        if stages.len() <= attempt {
            stages.resize_with(attempt + 1, || None);
        }
        stages[attempt] = Some((session, vote));
    }

    /// Every logged call, in order.
    pub(crate) fn entries(&self) -> Vec<Entry> {
        self.state.lock().entries.clone()
    }

    /// The calls on the objects of definition `def`.
    pub(crate) fn calls(&self, def: usize) -> Vec<Call> {
        let state = self.state.lock();
        let calls = state.entries.iter().filter(|entry| entry.def == def);
        calls.map(|entry| entry.call).collect()
    }

    /// The number of logged calls of `call`.
    pub(crate) fn count(&self, call: Call) -> usize {
        let state = self.state.lock();
        state
            .entries
            .iter()
            .filter(|entry| entry.call == call)
            .count()
    }

    /// Every broken rule that a probe saw.
    pub(crate) fn violations(&self) -> Vec<String> {
        self.state.lock().violations.clone()
    }

    pub(crate) fn clear(&self) {
        self.state.lock().entries.clear();
    }

    /// Completes when an object of definition `def` got `call`.
    pub(crate) async fn called(&self, def: usize, call: Call) {
        let called = |entry: &Entry| entry.def == def && entry.call == call;
        self.until(|state| state.entries.iter().any(called)).await;
    }

    /// Completes when a probe saw a broken rule.
    pub(crate) async fn violated(&self) {
        self.until(|state| !state.violations.is_empty()).await;
    }

    async fn until(&self, done: impl Fn(&State) -> bool) {
        loop {
            let mut changed = pin!(self.changed.notified());
            changed.as_mut().enable();
            if done(&self.state.lock()) {
                return;
            }
            changed.await;
        }
    }

    /// Runs `change` on the state, and wakes each wait.
    fn change<R>(&self, change: impl FnOnce(&mut State) -> R) -> R {
        let changed = change(&mut self.state.lock());
        self.changed.notify_waiters();
        changed
    }

    /// Adds `entry`, and returns its index.
    fn push(&self, entry: Entry) -> usize {
        self.change(|state| {
            state.entries.push(entry);
            state.entries.len() - 1
        })
    }

    fn violate(&self, violation: String) {
        self.change(|state| state.violations.push(violation));
    }
}

impl Probe {
    /// Adds the record of attempt `record`, with its fault.
    pub(crate) fn hold(&mut self, record: usize, fault: Fault) {
        self.records.push(record);
        self.fault = self.fault.with(fault);
    }

    fn entry(&self, call: Call) -> Entry {
        Entry {
            object: self.id,
            def: self.def,
            call,
            ok: None,
            records: self.records.clone(),
            members: self.members.clone(),
        }
    }

    fn log(&self, call: Call) -> usize {
        self.log.push(self.entry(call))
    }

    /// Whether a lane's group holds this object.
    fn group(&self) -> bool {
        !self.members.is_empty()
    }

    /// Logs `step`, and gives its future: it yields once, waits for the
    /// signal of a late step, then gives its scripted result. The future logs
    /// the result when it returns.
    fn step<'a>(
        &self,
        step: Step,
        signal: Signal<'a>,
    ) -> impl Future<Output = Result<(), ProbeError>> + Send + 'a {
        let (call, held) = if step == Step::PreFlush {
            (Call::PreFlush, self.fault.prepare)
        } else {
            (Call::Flush, self.fault.flush)
        };
        let group = self.group() && self.script.fails == Some(step);
        let failure = worst(held, group.then_some(ErrorCategory::Transient));
        let late = self.fault.late || (self.group() && self.script.late);
        let (log, at) = (self.log.clone(), self.log(call));
        async move {
            yield_now().await;
            if late {
                signal.on_cancel().await;
            }
            log.change(|state| state.entries[at].ok = Some(failure.is_none()));
            failure.map_or(Ok(()), |category| Err(ProbeError(category)))
        }
    }

    /// Checks that the stage of each attempt whose work a prepared object
    /// holds voted `Ready` before the object flushes. A stage that the log
    /// does not know breaks the rule.
    fn check_order(&self) {
        let unsealed = {
            let state = self.log.state.lock();
            self.records.iter().copied().find(|&attempt| {
                state
                    .stages
                    .get(attempt)
                    .and_then(Option::as_ref)
                    .is_none_or(|(session, vote)| !session.sealed() || *vote != StageVote::Ready)
            })
        };
        if let Some(attempt) = unsealed {
            self.log.violate(format!(
                "object {} flushed before the stage of attempt {attempt} voted Ready",
                self.id
            ));
        }
    }
}

impl Make {
    /// The factory of definition `def`, whose objects follow `script` and
    /// log to `log`.
    pub(crate) fn new(def: usize, script: Script, log: &Log) -> Self {
        Self {
            def,
            script,
            log: log.clone(),
        }
    }
}

impl ClassifyError for ProbeError {
    fn classify_error(&self) -> ErrorCategory {
        self.0
    }
}

impl Batch for Probe {
    type Error = ProbeError;

    fn flush(&mut self, signal: Signal<'_>) -> impl Future<Output = Result<(), ProbeError>> + Send {
        if self.prepared {
            self.check_order();
        } else if self.script.prepares {
            let violation = format!("object {} flushed without its prepare", self.id);
            self.log.violate(violation);
        }
        self.step(Step::Flush, signal)
    }

    fn should_flush(&self) -> bool {
        self.records.len() >= self.script.threshold
    }

    fn pre_flush(
        &mut self,
        signal: Signal<'_>,
    ) -> Option<impl Future<Output = Result<(), ProbeError>> + Send> {
        self.prepared = self.script.prepares;
        self.prepared.then(|| self.step(Step::PreFlush, signal))
    }

    fn post_flush(self) -> impl Future<Output = Result<(), ProbeError>> + Send {
        self.log(Call::PostFlush);
        ready(Ok(()))
    }

    fn abort(self) -> impl Future<Output = Result<(), ProbeError>> + Send {
        self.log(Call::Abort);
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

impl Merge for Probe {
    /// Checks that the lane merges no member into a group of two or more
    /// members whose `should_flush` holds.
    fn merge(&mut self, other: &Self) {
        if self.members.len() >= 2 && self.should_flush() {
            self.log
                .violate(format!("object {} merged after should_flush", self.id));
        }
        self.records.extend_from_slice(&other.records);
        self.fault = self.fault.with(other.fault);
        self.members.push(other.id);
        self.log(Call::Merged);
    }
}

impl Drop for Probe {
    fn drop(&mut self) {
        self.log(Call::Dropped);
    }
}

impl Factory for Make {
    type Batch = Probe;

    fn make(&self) -> Probe {
        let id = self.log.change(|state| {
            state.objects += 1;
            state.objects
        });
        let probe = Probe {
            id,
            def: self.def,
            script: self.script,
            log: self.log.clone(),
            records: Vec::new(),
            members: Vec::new(),
            fault: Fault::default(),
            prepared: false,
        };
        probe.log(Call::Made);
        probe
    }
}

impl AsyncFactory for Open {
    type Batch = Probe;

    /// Fails the open of a group after one step when the script says so.
    async fn open(&self) -> Result<Probe, ProbeError> {
        let group = HANDLER.try_with(|()| ()).is_err();
        if group && self.0.script.fails == Some(Step::Open) {
            sleep(Duration::from_millis(50)).await;
            return Err(ProbeError(ErrorCategory::Transient));
        }
        yield_now().await;
        Ok(self.0.make())
    }
}

/// A scripted result: success most of the time, else a failure of any
/// category.
pub(crate) fn outcome(g: &mut Gen) -> Option<ErrorCategory> {
    (u8::arbitrary(g) % 3 == 0).then(|| *g.choose(&CATEGORIES).unwrap_or(&CATEGORIES[0]))
}

/// The more severe of two failures.
fn worst(a: Option<ErrorCategory>, b: Option<ErrorCategory>) -> Option<ErrorCategory> {
    a.into_iter()
        .chain(b)
        .max_by_key(|category| category.severity())
}
