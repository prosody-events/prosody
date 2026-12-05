//! The scripted event and its one-attempt model.

use super::*;
use crate::batch::Signal;
use quickcheck::{Arbitrary, Gen};

/// The most scripted attempts. A later attempt succeeds.
const MAX_STEPS: usize = 4;

/// The error categories, in generator order.
const CATEGORIES: [ErrorCategory; 3] = [
    ErrorCategory::Transient,
    ErrorCategory::Permanent,
    ErrorCategory::Terminal,
];

/// The event kinds, in generator order.
const KINDS: [Kind; 3] = [Kind::Message, Kind::Excise, Kind::Timer];

/// The kind of the scripted event.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Kind {
    Message,
    Excise,
    Timer,
}

/// What the layer above the leaf does with a leaf success.
#[derive(Clone, Copy, Debug)]
pub(super) enum After {
    Keep,
    Fail(ErrorCategory),
    Bypass,
}

/// One scripted attempt: whether the leaf writes, its batch work, the leaf
/// result, then the layer above it.
#[derive(Clone, Copy, Debug)]
pub(super) struct Step {
    pub(super) writes: bool,
    pub(super) work: Option<Work>,
    pub(super) leaf: Option<ErrorCategory>,
    pub(super) after: After,
}

/// The batch work of one attempt: whether its object prepares, the scripted
/// failures of its prepare and its flush, and whether each step returns only
/// after the cancel signal fired. The handler of a late attempt cancels it.
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct Work {
    pub(super) prepares: bool,
    pub(super) prepare: Option<ErrorCategory>,
    pub(super) flush: Option<ErrorCategory>,
    pub(super) late: bool,
}

/// The step after the script ends.
const SUCCESS: Step = Step {
    writes: true,
    work: None,
    leaf: None,
    after: After::Keep,
};

/// A store fault for the cart collection.
#[derive(Clone, Copy, Debug)]
pub(super) enum Fault {
    /// Rejects this many stage writes.
    Stage(ErrorCategory, u32),
    /// Rejects this many promote writes. Every category repeats until the
    /// fault disarms.
    Promote(ErrorCategory, u32),
}

/// One event: its kind, its attempts, a fault, and the attempt that starts
/// shutdown.
#[derive(Clone, Debug)]
pub(super) struct Script {
    pub(super) kind: Kind,
    steps: Vec<Step>,
    pub(super) fault: Option<Fault>,
    pub(super) stop: Option<usize>,
}

/// The model of one event: its settled outcome, and the ends of its batch
/// objects.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Model {
    pub(super) expect: Expect,
    /// The objects that abort.
    pub(super) aborts: usize,
    /// The objects that reach `post_flush`.
    pub(super) post_flushes: usize,
    /// The attempts whose handler succeeded and whose end failed.
    pub(super) phases: Vec<usize>,
}

/// The settled outcome of one event.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Expect {
    /// The source commits with the attempt number whose cells committed, or
    /// 0 for the base state. The dedup id is recorded when `dedup` is set.
    Commit { value: u8, dedup: bool },
    /// The source aborts. Admission leaves the base state.
    Abort,
}

impl Arbitrary for Script {
    fn arbitrary(g: &mut Gen) -> Self {
        let category = |g: &mut Gen| CATEGORIES[usize::arbitrary(g) % CATEGORIES.len()];
        let failure = |g: &mut Gen| (u8::arbitrary(g) % 3 == 0).then(|| category(g));
        let mut steps: Vec<_> = (0..=usize::arbitrary(g) % MAX_STEPS)
            .map(|_| Step {
                writes: u8::arbitrary(g) % 4 != 0,
                work: bool::arbitrary(g).then(|| Work {
                    prepares: bool::arbitrary(g),
                    prepare: failure(g),
                    flush: failure(g),
                    late: u8::arbitrary(g) % 4 == 0,
                }),
                leaf: bool::arbitrary(g).then(|| category(g)),
                after: match u8::arbitrary(g) % 4 {
                    0 => After::Fail(category(g)),
                    1 => After::Bypass,
                    _ => After::Keep,
                },
            })
            .collect();
        let count = 1 + u32::arbitrary(g) % 3;
        let fault = match u8::arbitrary(g) % 3 {
            0 => Some(Fault::Stage(category(g), count)),
            1 => Some(Fault::Promote(category(g), count)),
            _ => None,
        };
        let stop = (u8::arbitrary(g) % 4 == 0).then(|| 1 + usize::arbitrary(g) % steps.len());
        // The attempt that starts shutdown uses no batch, so its seal alone
        // decides its outcome.
        if let Some(step) = stop.and_then(|stop| steps.get_mut(stop - 1)) {
            step.work = None;
        }
        Self {
            kind: KINDS[usize::arbitrary(g) % KINDS.len()],
            steps,
            fault,
            stop,
        }
    }

    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        let mut smaller = Vec::new();
        if self.steps.len() > 1 && self.stop.is_none_or(|stop| stop < self.steps.len()) {
            let mut next = self.clone();
            next.steps.pop();
            smaller.push(next);
        }
        for next in [
            Self {
                fault: None,
                ..self.clone()
            },
            Self {
                stop: None,
                ..self.clone()
            },
        ] {
            if next.fault.is_some() != self.fault.is_some() || next.stop != self.stop {
                smaller.push(next);
            }
        }
        Box::new(smaller.into_iter())
    }
}

impl Script {
    pub(super) fn step(&self, attempt: usize) -> Step {
        self.steps.get(attempt - 1).copied().unwrap_or(SUCCESS)
    }

    /// The model: retry repeats each transient result. A permanent stage
    /// fault rejects the stage of each sealed attempt that writes, until the
    /// fault disarms. An attempt that writes nothing stages nothing. The end
    /// of a successful handler call can fail the attempt, as [`Work::end`]
    /// gives.
    pub(super) fn model(&self) -> Model {
        let mut rejections = match self.fault {
            Some(Fault::Stage(ErrorCategory::Permanent, count)) => count,
            _ => 0,
        };
        let records = self.kind != Kind::Timer;
        let mut model = Model {
            expect: Expect::Abort,
            aborts: 0,
            post_flushes: 0,
            phases: Vec::new(),
        };
        for attempt in 1..=self.steps.len() + 1 {
            let step = self.step(attempt);
            let stages = step.leaf.is_none() && step.writes;
            let rejected = stages && rejections > 0;
            rejections = rejections.saturating_sub(u32::from(stages));
            let leaf = match (step.leaf, step.work) {
                (Some(category), work) => {
                    model.aborts += usize::from(work.is_some());
                    Err(category)
                }
                (None, Some(work)) => {
                    let (result, flushed) = work.end(rejected);
                    if result.is_err() {
                        model.phases.push(attempt);
                        model.aborts += usize::from(!flushed);
                    }
                    result
                }
                (None, None) => Ok(()),
            };
            let result = match (leaf, step.after) {
                (Err(category), _) | (Ok(()), After::Fail(category)) => Err(category),
                (Ok(()), After::Bypass) => Ok(false),
                (Ok(()), After::Keep) => Ok(true),
            };
            if self.stop == Some(attempt) {
                // Shutdown stops each stage and each dedup record. A success
                // that needs neither still commits.
                model.expect = match result {
                    Ok(keep) if !(step.writes || (keep && records)) => Expect::Commit {
                        value: 0,
                        dedup: false,
                    },
                    _ => Expect::Abort,
                };
                return model;
            }
            model.post_flushes = usize::from(result == Ok(true) && step.work.is_some());
            model.expect = match result {
                Err(ErrorCategory::Transient) => continue,
                Err(ErrorCategory::Terminal) => Expect::Abort,
                Err(ErrorCategory::Permanent) => Expect::Commit {
                    value: 0,
                    dedup: records,
                },
                Ok(true) if !rejected => Expect::Commit {
                    value: if step.writes {
                        u8::try_from(attempt).unwrap_or(u8::MAX)
                    } else {
                        0
                    },
                    dedup: records,
                },
                Ok(_) => Expect::Commit {
                    value: 0,
                    dedup: false,
                },
            };
            return model;
        }
        model
    }
}

impl Work {
    /// A scripted step: waits for the cancel signal when the work is late,
    /// then returns `failure`.
    pub(super) async fn step(
        self,
        signal: Signal<'_>,
        failure: Option<ErrorCategory>,
        step: &'static str,
    ) -> Result<(), TestError> {
        if self.late {
            signal.on_cancel().await;
        }
        failure.map_or(Ok(()), |category| Err(TestError(category, step)))
    }

    /// The end of a successful handler call, after a stage that keyed state
    /// `rejected` or not: the result of the phases, and whether the flush
    /// returned `Ok`. A rejected stage fails the attempt `Permanent` only
    /// when the object prepares, and then no flush runs. A late step fails
    /// `Transient`.
    fn end(self, rejected: bool) -> (Result<(), ErrorCategory>, bool) {
        let late = |failure: Option<ErrorCategory>| {
            failure.map(|category| {
                if self.late {
                    ErrorCategory::Transient
                } else {
                    category
                }
            })
        };
        let first = late(if self.prepares {
            self.prepare
        } else {
            self.flush
        });
        let stage = (rejected && self.prepares).then_some(ErrorCategory::Permanent);
        let second =
            (self.prepares && first.is_none() && stage.is_none()).then_some(late(self.flush));
        let flushed = match second {
            Some(flush) => flush.is_none(),
            None => !self.prepares && first.is_none(),
        };
        let failure = [first, second.flatten(), stage]
            .into_iter()
            .flatten()
            .max_by_key(|category| category.severity());
        (failure.map_or(Ok(()), Err), flushed)
    }
}
