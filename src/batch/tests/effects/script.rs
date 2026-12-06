//! The script of the commit property, and the ledger that models one
//! attempt: the records that the broker must confirm, the application timers
//! that the store must hold, and the first failed commit.

use super::super::CATEGORIES;
use super::model::{Answer, Model};
use super::{Held, TOPIC, send};
use crate::batch::{ApplyError, Outbox};
use crate::consumer::event_context::EventContext;
use crate::error::ErrorCategory;
use crate::state::access::StateAccessError;
use crate::timers::TimerType;
use crate::timers::datetime::CompactDateTime;
use color_eyre::eyre::{Result, bail, ensure, eyre};
use quickcheck::{Arbitrary, Gen};
use std::collections::{BTreeSet, HashSet};

/// The number of distinct event ids that the records use.
pub(super) const IDS: u8 = 3;

/// The span of new timer times of each attempt. Each attempt schedules only
/// new times, so a time that the store holds twice comes from one call that
/// two flushes applied.
const TIMES: u32 = 64;

/// One application timer call. A schedule and a replace take a new time. An
/// unschedule takes a held time by its index, or a time that no call
/// scheduled.
#[derive(Clone, Copy, Debug)]
pub(super) enum Timer {
    Schedule,
    Unschedule(u8),
    Clear,
    Replace,
}

/// One operation of a handler.
#[derive(Clone, Copy, Debug)]
pub(super) enum Op {
    /// A send with an optional event id.
    Send(Option<u8>),
    /// An excise. Its key is the text of its tag.
    Excise,
    /// An application timer call.
    Timer(Timer),
    /// A read of the application timers.
    Read,
    /// An access of the probe object.
    Use,
}

/// One step of a handler: an operation, or a commit.
#[derive(Clone, Debug)]
pub(super) enum Step {
    Op(Op),
    Commit(Commit),
}

/// A commit step. The `during` operations and a `twin` commit come while the
/// commit's flush runs. A `guarded` commit runs while a guard of the probe
/// object is alive, in the first attempt only. The handler drops a `dropped`
/// commit after that many yields. Only a commit with a `twin` drops, because
/// the twin waits for the flush of the dropped commit, and an access before
/// that end fails `Busy`. For the same reason, no `during` operation uses the
/// probe object.
#[derive(Clone, Debug)]
pub(super) struct Commit {
    pub(super) during: Vec<Op>,
    pub(super) twin: bool,
    pub(super) guarded: bool,
    pub(super) dropped: Option<u8>,
}

/// The steps of each attempt, the producer's answers and send timeout, and
/// the instant of the first attempt's cancel, in milliseconds. `faults` timer
/// writes fail with `category`. With a `tail`, a commit starts as the
/// handler returns, and with `Some(true)` its flush starts before the call
/// ends.
#[derive(Clone, Debug)]
pub(super) struct Script {
    pub(super) steps: Vec<Step>,
    pub(super) answers: Vec<Answer>,
    pub(super) timeout: Option<u8>,
    pub(super) stop: Option<u8>,
    pub(super) faults: u8,
    pub(super) category: ErrorCategory,
    pub(super) tail: Option<bool>,
}

/// The model of one attempt: the next tag, the event ids that the attempt
/// held, the tags that the broker must confirm, the held timers after each
/// call, whether the attempt used the probe object, and the error of its
/// first failed commit.
#[derive(Default)]
pub(super) struct Ledger {
    tag: u8,
    ids: HashSet<u8>,
    pub(super) expected: Vec<u8>,
    next: u32,
    held: BTreeSet<CompactDateTime>,
    pub(super) states: Vec<Vec<CompactDateTime>>,
    pub(super) used: bool,
    pub(super) failed: Option<ApplyError>,
}

impl Ledger {
    /// The ledger of attempt `attempt` over the timers `stored`.
    pub(super) fn new(attempt: usize, stored: &[CompactDateTime]) -> Result<Self> {
        Ok(Self {
            next: TIMES * u32::try_from(attempt)?,
            held: stored.iter().copied().collect(),
            states: vec![stored.to_vec()],
            ..Self::default()
        })
    }

    /// Sends the next tag with `id` through `context`. The record is expected
    /// when it has no id, or when its id is new in the attempt and the
    /// producer did not send it yet.
    pub(super) fn send(&mut self, context: &Held, model: &Model, id: Option<u8>) -> Result<()> {
        if id.is_none_or(|id| !model.sent(id.into()) && self.ids.insert(id)) {
            self.expected.push(self.tag);
        }
        send(context, self.tag, id)?;
        self.tag += 1;
        Ok(())
    }

    /// Excises the key whose text is the next tag through `context`. An
    /// excise has no event id, so the record is always expected.
    pub(super) fn excise(&mut self, context: &Held) -> Result<()> {
        self.expected.push(self.tag);
        context.excise(TOPIC.into(), &self.tag.to_string())?;
        self.tag += 1;
        Ok(())
    }

    /// Picks the time of `call`, and applies the call to the held timers.
    pub(super) fn timer(&mut self, call: Timer) -> CompactDateTime {
        let new = CompactDateTime::from(self.next);
        if matches!(call, Timer::Clear | Timer::Replace) {
            self.held.clear();
        }
        let time = match call {
            Timer::Unschedule(index) => {
                let index = usize::from(index) % (self.held.len() + 1);
                let time = self.held.iter().nth(index).copied().unwrap_or(new);
                self.held.remove(&time);
                time
            }
            Timer::Schedule | Timer::Replace => {
                self.next += 1;
                self.held.insert(new);
                new
            }
            Timer::Clear => new,
        };
        self.states.push(self.state());
        time
    }

    /// The held timers, sorted.
    pub(super) fn state(&self) -> Vec<CompactDateTime> {
        self.held.iter().copied().collect()
    }

    /// Checks the result of a commit that the handler awaited. The first
    /// failure is a guard's `Busy` or a fault of the script, and each later
    /// commit fails with it.
    pub(super) fn observe(
        &mut self,
        committed: Result<(), StateAccessError>,
        guarded: bool,
        clean: bool,
    ) -> Result<()> {
        match (committed, self.failed) {
            (Ok(()), None) => ensure!(!guarded, "a guarded commit succeeded"),
            (Ok(()), Some(first)) => bail!("a commit succeeded after {first}"),
            (Err(StateAccessError::Apply(error)), None) => {
                ensure!(!clean || guarded, "a clean commit failed: {error}");
                ensure!(
                    !guarded || matches!(error, ApplyError::Busy { .. }),
                    "a guarded commit failed with {error}"
                );
                self.failed = Some(error);
            }
            (Err(StateAccessError::Apply(error)), Some(first)) => {
                ensure!(
                    error == first,
                    "a later commit failed with {error}, not {first}"
                );
            }
            (Err(other), _) => bail!("a commit failed with {other}"),
        }
        Ok(())
    }
}

impl Arbitrary for Timer {
    fn arbitrary(g: &mut Gen) -> Self {
        match u8::arbitrary(g) % 6 {
            0 | 1 => Self::Schedule,
            2 | 3 => Self::Unschedule(u8::arbitrary(g)),
            4 => Self::Clear,
            _ => Self::Replace,
        }
    }
}

impl Timer {
    /// Makes the call at `time` through `context`.
    pub(super) async fn issue(self, context: &Held, time: CompactDateTime) -> Result<()> {
        let application = TimerType::Application;
        let result = match self {
            Self::Schedule => context.schedule(time, application).await,
            Self::Unschedule(_) => context.unschedule(time, application).await,
            Self::Clear => context.clear_scheduled(application).await,
            Self::Replace => context.clear_and_schedule(time, application).await,
        };
        result.map_err(|error| eyre!("{error}"))
    }
}

impl Op {
    /// An operation. One `during` a commit never uses the probe object.
    fn pick(g: &mut Gen, during: bool) -> Self {
        match u8::arbitrary(g) % if during { 4 } else { 9 } {
            0 | 4 | 5 => Self::Send(bool::arbitrary(g).then(|| u8::arbitrary(g) % IDS)),
            1 | 6 | 7 => Self::Timer(Timer::arbitrary(g)),
            2 => Self::Read,
            3 => Self::Excise,
            _ => Self::Use,
        }
    }
}

impl Arbitrary for Step {
    fn arbitrary(g: &mut Gen) -> Self {
        if u8::arbitrary(g) % 4 != 0 {
            return Self::Op(Op::pick(g, false));
        }
        let (during, twin) = (usize::arbitrary(g) % 3, bool::arbitrary(g));
        Self::Commit(Commit {
            during: (0..during).map(|_| Op::pick(g, true)).collect(),
            twin,
            guarded: u8::arbitrary(g) % 4 == 0,
            dropped: (twin && bool::arbitrary(g)).then(|| u8::arbitrary(g) % 3),
        })
    }
}

impl Arbitrary for Script {
    fn arbitrary(g: &mut Gen) -> Self {
        let steps = usize::arbitrary(g) % 10;
        let (faulty, answers) = (bool::arbitrary(g), usize::arbitrary(g) % 10);
        Self {
            steps: (0..steps).map(|_| Step::arbitrary(g)).collect(),
            answers: (0..answers)
                .map(|_| {
                    if faulty {
                        Answer::arbitrary(g)
                    } else {
                        Answer::Delivers(u8::arbitrary(g) % 50)
                    }
                })
                .collect(),
            timeout: bool::arbitrary(g).then(|| u8::arbitrary(g)),
            stop: (u8::arbitrary(g) % 4 == 0).then(|| u8::arbitrary(g) % 50),
            faults: if faulty { u8::arbitrary(g) % 3 } else { 0 },
            category: *g.choose(&CATEGORIES).unwrap_or(&CATEGORIES[0]),
            tail: bool::arbitrary(g).then(|| bool::arbitrary(g)),
        }
    }

    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        let script = self.clone();
        let parts = (self.steps.clone(), self.answers.clone());
        Box::new(parts.shrink().map(move |(steps, answers)| Self {
            steps,
            answers,
            ..script.clone()
        }))
    }
}
