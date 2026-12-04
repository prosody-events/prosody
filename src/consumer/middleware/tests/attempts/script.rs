//! The scripted event and its one-attempt model.

use super::*;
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

/// One scripted attempt: the leaf result, then the layer above it.
#[derive(Clone, Copy, Debug)]
pub(super) struct Step {
    pub(super) leaf: Option<ErrorCategory>,
    pub(super) after: After,
}

/// The step after the script ends.
const SUCCESS: Step = Step {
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

/// The settled outcome of one event.
#[derive(Debug, PartialEq, Eq)]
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
        let steps: Vec<_> = (0..=usize::arbitrary(g) % MAX_STEPS)
            .map(|_| Step {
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
    /// fault rejects the stage of each sealed attempt until it disarms.
    pub(super) fn expect(&self) -> Expect {
        let mut rejections = match self.fault {
            Some(Fault::Stage(ErrorCategory::Permanent, count)) => count,
            _ => 0,
        };
        let records = self.kind != Kind::Timer;
        for attempt in 1..=self.steps.len() + 1 {
            let step = self.step(attempt);
            let rejected = step.leaf.is_none() && rejections > 0;
            rejections = rejections.saturating_sub(u32::from(step.leaf.is_none()));
            if self.stop == Some(attempt) {
                return Expect::Abort;
            }
            let result = match (step.leaf, step.after) {
                (Some(category), _) | (None, After::Fail(category)) => Err(category),
                (None, After::Bypass) => Ok(false),
                (None, After::Keep) => Ok(true),
            };
            return match result {
                Err(ErrorCategory::Transient) => continue,
                Err(ErrorCategory::Terminal) => Expect::Abort,
                Err(ErrorCategory::Permanent) => Expect::Commit {
                    value: 0,
                    dedup: records,
                },
                Ok(final_result) if final_result && !rejected => Expect::Commit {
                    value: u8::try_from(attempt).unwrap_or(u8::MAX),
                    dedup: records,
                },
                Ok(_) => Expect::Commit {
                    value: 0,
                    dedup: false,
                },
            };
        }
        Expect::Abort
    }
}
