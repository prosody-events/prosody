//! The traces of the retry property, and the model that follows them.

use super::*;
use crate::timers::change::tests::TIMES;
use quickcheck::{Arbitrary, Gen};

/// The times of the application timers. The indices of a trace name them.
pub(super) type Instants = [CompactDateTime; TIMES];

/// The timers of a key before its first step, and the steps. All times are in
/// the future, as an entry that an earlier release added before its timer
/// fired.
#[derive(Clone, Debug)]
pub(super) struct Trace {
    pub(super) start: [Start; TIMES],
    pub(super) steps: Vec<Step>,
}

/// Where the timer at one time is before the first step.
#[derive(Clone, Copy, Debug)]
pub(super) enum Start {
    Absent,
    Scheduled,
    Queued,
}

/// One timer that fires, and the handler call that it can cause.
#[derive(Clone, Debug)]
pub(super) struct Step {
    /// The application timer that fires, if it is scheduled. `None` fires the
    /// retry timer.
    pub(super) fires: Option<u8>,
    pub(super) calls: Vec<Call>,
    /// Whether the handler commits after `calls` and then makes `later`.
    pub(super) commits: bool,
    pub(super) later: Vec<Call>,
    /// The calls of the hook, which apply at once.
    pub(super) hook: Vec<Call>,
    pub(super) end: End,
}

/// How a step ends when it calls the handler.
#[derive(Clone, Copy, Debug)]
pub(super) enum End {
    /// The source commits.
    Commits,
    /// The handler succeeds, and the delivery of its send fails.
    SendFails,
    /// The handler fails with a permanent error.
    Rejects,
    /// The handler fails with a terminal error, and the partition stays
    /// assigned.
    Stops,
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
pub(super) struct Model {
    pub(super) queue: BTreeSet<CompactDateTime>,
    pub(super) timers: BTreeSet<CompactDateTime>,
    pub(super) retry_count: u32,
}

/// What one handler call saw.
#[derive(Debug, Default, PartialEq)]
pub(super) struct Seen {
    /// The time of the timer that the handler ran.
    pub(super) ran: Option<CompactDateTime>,
    /// The timers that `scheduled` gave at the start, after `calls`, after
    /// `later`, and after `hook`.
    pub(super) listed: Vec<Vec<CompactDateTime>>,
    /// Whether the hook was `after_commit`.
    pub(super) applied: Option<bool>,
}

impl Model {
    /// Applies `step`, which fired `trigger`. Returns what its handler call
    /// must see, and the state that must be committed.
    pub(super) fn apply(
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
        seen.listed.push(self.listed(retried));
        self.call(instants, retried, &step.calls);
        seen.listed.push(self.listed(retried));
        if step.commits {
            kept = (self.queue.clone(), self.timers.clone());
            self.call(instants, retried, &step.later);
            seen.listed.push(self.listed(retried));
        }

        let checkpoint = step.commits.then_some(2 * index);
        let last = 2 * index + u32::from(step.commits);
        if matches!(step.end, End::Rejects | End::Stops | End::Recovers(_)) {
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
            End::Abandons | End::Stops | End::Recovers(_) => checkpoint,
        };

        for call in &step.hook {
            self.call(instants, Some(time), &[*call]);
        }
        seen.listed.push(self.listed(Some(time)));
        // The source of a first fire fires again after redelivery.
        if retried.is_none() && matches!(step.end, End::Abandons | End::Stops | End::Recovers(_)) {
            self.timers.insert(time);
        }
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

impl Arbitrary for Trace {
    fn arbitrary(g: &mut Gen) -> Self {
        let steps = 1 + usize::arbitrary(g) % 6;
        Self {
            start: [(); TIMES].map(|()| {
                let starts = [Start::Absent, Start::Scheduled, Start::Queued];
                starts[usize::arbitrary(g) % starts.len()]
            }),
            steps: (0..steps).map(|_| Step::arbitrary(g)).collect(),
        }
    }

    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        let start = self.start;
        let steps = self.steps.shrink();
        Box::new(steps.map(move |steps| Self { start, steps }))
    }
}

impl Arbitrary for Step {
    fn arbitrary(g: &mut Gen) -> Self {
        let mut calls = || -> Vec<Call> {
            let calls = usize::arbitrary(g) % 4;
            (0..calls).map(|_| Call::arbitrary(g)).collect()
        };
        let (calls, later, hook) = (calls(), calls(), calls());
        Self {
            fires: (u8::arbitrary(g) % 3 == 0).then(|| u8::arbitrary(g) % TIMES as u8),
            calls,
            commits: bool::arbitrary(g),
            later,
            hook,
            end: End::arbitrary(g),
        }
    }

    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        let step = self.clone();
        let hook = self.hook.clone();
        let calls = (self.calls.clone(), self.commits, self.later.clone(), hook).shrink();
        Box::new(calls.map(move |(calls, commits, later, hook)| Self {
            calls,
            commits,
            later,
            hook,
            ..step.clone()
        }))
    }
}

impl Arbitrary for End {
    fn arbitrary(g: &mut Gen) -> Self {
        match u8::arbitrary(g) % 8 {
            0 => Self::SendFails,
            1 => Self::Rejects,
            2 => Self::Abandons,
            6 => Self::Stops,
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
