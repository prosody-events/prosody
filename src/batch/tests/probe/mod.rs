//! The scripted batch object that the batch, merger, and middleware tests
//! share.
//!
//! A probe holds the records of the attempts whose work it took, and logs each
//! call with them. A step fails when a record that the object holds fails that
//! step. A group object also fails or waits as its definition says.

use crate::batch::set::{Kind, Register};
use crate::batch::{
    AsyncFactory, Batch, CancelSignal, Definition, Factory, FromFactory, Measure, Merge,
};
use crate::error::{ClassifyError, ErrorCategory};
use crate::state::session::StageStatus;
use quickcheck::{Arbitrary, Gen};
use std::future::ready;
use std::num::NonZeroUsize;
use std::time::Duration;
use thiserror::Error;
use tokio::task::yield_now;
use tokio::time::{Instant, sleep};

mod log;

pub(crate) use log::{Call, Entry, Log};

/// A definition whose objects have no pre-flush, have no limit, and never fail
/// as a group.
pub(crate) const PLAIN: Script = Script {
    pre_flushes: false,
    max_size: None,
    max_messages: None,
    fails: None,
    late: false,
};

/// The categories that a scripted failure can have.
pub(crate) const CATEGORIES: [ErrorCategory; 3] = [
    ErrorCategory::Transient,
    ErrorCategory::Permanent,
    ErrorCategory::Terminal,
];

/// The time of a late group's `abort`: longer than the time limit of any
/// group.
const ABORT: Duration = Duration::from_secs(5);

tokio::task_local! {
    /// Set while a handler runs, so a factory can tell the open of an
    /// attempt's object from the open of a merger's group.
    pub(crate) static HANDLER: ();
}

/// The tables of a subscription of one probe definition whose factory makes
/// its objects without waiting.
pub(crate) type ProbeTables = <Definition<FromFactory<Make>> as Register>::Tables;

/// The script of one definition.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Script {
    /// Whether each object has a pre-flush.
    pub(crate) pre_flushes: bool,
    /// The `max_size` of the definition. The size of an object is the sum
    /// of [`weight`] over its records.
    pub(crate) max_size: Option<NonZeroUsize>,
    /// The `max_messages` of the definition.
    pub(crate) max_messages: Option<NonZeroUsize>,
    /// The step at which each group object fails.
    pub(crate) fails: Option<Step>,
    /// Whether each group step returns only after its signal fires, and each
    /// group `abort` outlasts the time limit of its group.
    pub(crate) late: bool,
}

/// What a record does to each object that holds it. It sets the failure of the
/// pre-flush and of the flush. It also sets whether those steps return only
/// after the cancel signal fires. `None` is success.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Fault {
    pub(crate) pre_flush: Option<ErrorCategory>,
    pub(crate) flush: Option<ErrorCategory>,
    pub(crate) late: bool,
}

/// A step of an object. Only an async factory runs `Open`, its make.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Step {
    Open,
    PreFlush,
    Flush,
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
    pre_flushed: bool,
}

/// The factory of a definition whose objects it makes without waiting.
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
            pre_flush: worst(self.pre_flush, other.pre_flush),
            flush: worst(self.flush, other.flush),
            late: self.late || other.late,
        }
    }
}

impl Arbitrary for Fault {
    fn arbitrary(g: &mut Gen) -> Self {
        Self {
            pre_flush: outcome(g),
            flush: outcome(g),
            late: u8::arbitrary(g) % 4 == 0,
        }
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
            at: Instant::now(),
        }
    }

    fn log(&self, call: Call) -> usize {
        self.log.push(self.entry(call))
    }

    /// Whether a merger's group holds this object.
    fn group(&self) -> bool {
        !self.members.is_empty()
    }

    /// The sum of [`weight`] over the records of the object.
    fn weight(&self) -> usize {
        self.records.iter().copied().map(weight).sum()
    }

    /// Logs `step`, and returns its future: it yields once, waits for the
    /// signal of a late step, then returns its scripted result. The future logs
    /// the result when it returns.
    fn step<'a>(
        &self,
        step: Step,
        signal: CancelSignal<'a>,
    ) -> impl Future<Output = Result<(), ProbeError>> + Send + 'a {
        let (call, held) = if step == Step::PreFlush {
            (Call::PreFlush, self.fault.pre_flush)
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

    /// Checks that the stage of each attempt whose work a pre-flushed object
    /// holds returned `Ready` before the object flushes. A stage that the log
    /// does not know breaks the rule.
    fn check_order(&self) {
        let unstaged = {
            let state = self.log.state.lock();
            self.records.iter().copied().find(|&attempt| {
                state
                    .stages
                    .get(attempt)
                    .and_then(Option::as_ref)
                    .is_none_or(|(session, status)| {
                        !session.staged() || *status != StageStatus::Ready
                    })
            })
        };
        if let Some(attempt) = unstaged {
            self.log.violate(format!(
                "object {} flushed before the stage of attempt {attempt} returned Ready",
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

    fn flush(
        &mut self,
        signal: CancelSignal<'_>,
    ) -> impl Future<Output = Result<(), ProbeError>> + Send {
        if self.pre_flushed {
            self.check_order();
        } else if self.script.pre_flushes {
            let violation = format!("object {} flushed without its pre-flush", self.id);
            self.log.violate(violation);
        }
        self.step(Step::Flush, signal)
    }

    fn pre_flush(
        &mut self,
        signal: CancelSignal<'_>,
    ) -> Option<impl Future<Output = Result<(), ProbeError>> + Send> {
        self.pre_flushed = self.script.pre_flushes;
        self.pre_flushed.then(|| self.step(Step::PreFlush, signal))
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

impl Measure for Probe {
    /// Checks that no merger asks a group object for its size.
    fn size(&self) -> usize {
        if self.group() {
            self.log
                .violate(format!("group object {} gave its size", self.id));
        }
        self.weight()
    }
}

impl Merge for Probe {
    /// Checks that the merger merges no member at a limit, and no member that
    /// takes the group past a limit. For `max_messages`, each record counts as
    /// one message. A call holds at most one record of each object, so an
    /// object holds at most as many records as messages.
    fn merge(&mut self, other: &Self) {
        let (size, messages) = (self.script.max_size, self.script.max_messages);
        let loads = [
            (size, self.weight(), other.weight()),
            (messages, self.records.len(), other.records.len()),
        ];
        for (limit, group, member) in loads {
            let Some(limit) = limit.map(NonZeroUsize::get) else {
                continue;
            };
            if member >= limit {
                let violation = format!("object {} merged {} at its limit", self.id, other.id);
                self.log.violate(violation);
            }
            if group + member > limit {
                let violation = format!("object {} merged past its limit", self.id);
                self.log.violate(violation);
            }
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
            pre_flushed: false,
        };
        probe.log(Call::Made);
        probe
    }
}

impl AsyncFactory for Open {
    type Batch = Probe;

    /// Fails the make of a group after one step when the script says so.
    async fn make(&self) -> Result<Probe, ProbeError> {
        let group = HANDLER.try_with(|()| ()).is_err();
        if group && self.0.script.fails == Some(Step::Open) {
            sleep(Duration::from_millis(50)).await;
            return Err(ProbeError(ErrorCategory::Transient));
        }
        yield_now().await;
        Ok(self.0.make())
    }
}

/// The size of record `record` in an object that gives its own size. Every
/// fourth record has size zero, so a group of such records can meet a
/// member at its limit.
pub(crate) fn weight(record: usize) -> usize {
    record % 4
}

/// `definition` with the limits of `script`.
pub(crate) fn limited<K: Kind<Batch = Probe>>(
    script: Script,
    mut definition: Definition<K>,
) -> Definition<K> {
    if let Some(size) = script.max_size {
        definition = definition.max_size(size);
    }
    if let Some(messages) = script.max_messages {
        definition = definition.max_messages(messages);
    }
    definition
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
