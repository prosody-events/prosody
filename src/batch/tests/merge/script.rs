//! The scripts of the merger property: keys over partitions, their attempts,
//! and the events that stop an attempt early.

use super::erased::Erased;
use super::subject::Typed;
use super::{GROUP_CAPACITY, isolation};
use crate::batch::tests::probe::{PLAIN, Script, Step};
use crate::batch::tests::status;
use crate::consumer::DemandType;
use crate::state::session::StageStatus;
use color_eyre::eyre::{Result, ensure};
use quickcheck::{Arbitrary, Gen};
use std::num::NonZeroUsize;
use std::time::Duration;

/// The partitions of a case.
pub(super) const PARTITIONS: usize = 3;

/// The most handler calls of a run.
const CALLS: usize = 3;

/// One run of the merger property.
#[derive(Clone, Debug)]
pub(super) struct Case {
    pub(super) defs: [Script; 2],
    pub(super) max_waits: [Duration; 2],
    pub(super) capacity: usize,
    pub(super) keys: Vec<Key>,
    /// When the subscription closes its mergers. `None` closes them after the
    /// last attempt.
    pub(super) close: Option<Duration>,
    /// The partition that a rebalance revokes, and when.
    pub(super) revoke: Option<(usize, Duration)>,
    /// Whether the first attempts of the keys join groups, whatever their
    /// demand. Only a clean case with no poison and no failed group sets it.
    /// A shrink keeps it, because a shrink only removes keys, attempts,
    /// events, and calls.
    pub(super) joins: bool,
}

/// One key: its partition and its attempts, which run one after another.
#[derive(Clone, Debug)]
pub(super) struct Key {
    pub(super) partition: usize,
    pub(super) attempts: Vec<Attempt>,
}

/// One attempt of a key.
#[derive(Clone, Copy, Debug)]
pub(super) struct Attempt {
    /// The definitions that the handler uses.
    pub(super) uses: [bool; 2],
    /// For each definition, whether the attempt's object fails each of its
    /// steps.
    pub(super) poison: [bool; 2],
    /// Whether the handler fails.
    pub(super) fails: bool,
    /// The handler calls: one for a single event, and two or more for a run.
    /// A run with failure demand is a reload of deferred messages.
    pub(super) calls: usize,
    /// The time of each handler call. The calls of a run stay within the run
    /// timeout, so the dedup middleware admits each call.
    pub(super) work: Duration,
    /// The time of the keyed-state stage.
    pub(super) stage: Duration,
    pub(super) status: StageStatus,
    pub(super) route: Route,
    pub(super) kind: Kind,
    /// When the attempt's future drops, from its start.
    pub(super) drop: Option<Duration>,
}

/// How an attempt reached its handler. The route sets only the demand that
/// the leaf handler gets, so it never changes a group.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Route {
    /// A first attempt, of a message that found its key free or one that
    /// waited in its key's queue.
    Normal,
    /// An attempt after a failure, or a reload of a deferred key.
    Failure,
}

/// The event of an attempt. Each call of a run has the kind of the run.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Kind {
    Message,
    Excise,
    /// A timer, which is always a single event.
    Timer,
}

impl Attempt {
    /// Whether the attempt succeeds when its key runs alone. A rejected stage
    /// fails a run of two or more calls, and an attempt whose object
    /// pre-flushed.
    pub(super) fn model(&self, defs: &[Script; 2]) -> bool {
        if self.fails || (0..2).any(|def| self.uses[def] && self.poison[def]) {
            return false;
        }
        let pre_flushed = (0..2).any(|def| self.uses[def] && defs[def].pre_flushes);
        match self.status {
            StageStatus::Ready => true,
            StageStatus::Rejected => self.calls == 1 && !pre_flushed,
            StageStatus::Abandoned => false,
        }
    }

    /// The demand of the attempt.
    pub(super) fn demand(&self) -> DemandType {
        match self.route {
            Route::Normal => DemandType::Normal,
            Route::Failure => DemandType::Failure { retry: 1 },
        }
    }

    fn arbitrary(g: &mut Gen, clean: bool, first: bool) -> Self {
        let rare = |g: &mut Gen| !clean && u8::arbitrary(g) % 6 == 0;
        let joining = clean && first;
        let kind = *g
            .choose(&[Kind::Message, Kind::Message, Kind::Excise, Kind::Timer])
            .unwrap_or(&Kind::Message);
        let calls = match kind {
            Kind::Timer => 1,
            Kind::Message | Kind::Excise => 1 + usize::from(u8::arbitrary(g)) % CALLS,
        };
        Self {
            uses: if joining {
                [true, true]
            } else {
                [bool::arbitrary(g), bool::arbitrary(g)]
            },
            poison: [rare(g), rare(g)],
            fails: rare(g),
            calls,
            work: match (joining, calls) {
                (true, _) => Duration::ZERO,
                (false, 1) => millis(g, 750),
                (false, _) => millis(g, 150),
            },
            stage: millis(g, 300),
            status: if clean { StageStatus::Ready } else { status(g) },
            route: *g
                .choose(&[Route::Normal, Route::Normal, Route::Failure])
                .unwrap_or(&Route::Normal),
            kind,
            drop: rare(g).then(|| millis(g, 1_200)),
        }
    }
}

impl Arbitrary for Case {
    /// A fifth of the cases are clean. Three tenths are clean except for one
    /// event of these three:
    ///
    /// - The first attempt poisons one definition, and the other definition has
    ///   a pre-flush. That attempt fails its pre-flush step while its
    ///   pre-flushed object waits in a merger with the work of other keys.
    /// - The group of one definition runs its pre-flush and then fails its
    ///   flush. Then each member runs its pre-flush and flushes alone in phase
    ///   2.
    /// - The first attempt drops while its object is in a group.
    fn arbitrary(g: &mut Gen) -> Self {
        let kind = u8::arbitrary(g) % 10;
        let clean = kind < 5;
        let mut keys: Vec<Key> = (0..2 + usize::from(u8::arbitrary(g) % 7))
            .map(|_| Key::arbitrary(g, clean))
            .collect();
        let mut defs = [script(g, clean), script(g, clean)];
        let max_waits = [max_wait(g, clean), max_wait(g, clean)];
        let def = usize::from(bool::arbitrary(g));
        if kind == 2 {
            keys[0].attempts[0].poison[def] = true;
            defs[1 - def].pre_flushes = true;
        }
        if kind == 3 {
            defs[def].pre_flushes = true;
            defs[def].fails = Some(Step::Flush);
        }
        if kind == 4 {
            keys[0].attempts[0].drop = Some(max_waits[0].min(max_waits[1]) / 2);
        }
        let rare = |g: &mut Gen| !clean && u8::arbitrary(g) % 5 == 0;
        Self {
            defs,
            max_waits,
            capacity: if clean {
                GROUP_CAPACITY
            } else {
                *g.choose(&[
                    0,
                    1,
                    2,
                    3,
                    3,
                    GROUP_CAPACITY,
                    GROUP_CAPACITY,
                    GROUP_CAPACITY,
                ])
                .unwrap_or(&2)
            },
            keys,
            close: rare(g).then(|| millis(g, 1_500)),
            revoke: rare(g).then(|| (usize::from(u8::arbitrary(g)) % PARTITIONS, millis(g, 1_500))),
            joins: kind < 2,
        }
    }

    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        let mut smaller = Vec::new();
        for index in 0..self.keys.len() {
            let mut case = self.clone();
            case.keys.remove(index);
            smaller.push(case);
        }
        for (index, key) in self.keys.iter().enumerate() {
            for attempt in 1..key.attempts.len() {
                let mut case = self.clone();
                case.keys[index].attempts.truncate(attempt);
                smaller.push(case);
            }
        }
        let events = Self {
            close: None,
            revoke: None,
            ..self.clone()
        };
        let quiet = (self.close.is_some() || self.revoke.is_some()).then_some(events);
        let (mut singles, mut runs) = (self.clone(), false);
        for attempt in singles.keys.iter_mut().flat_map(|key| &mut key.attempts) {
            runs |= attempt.calls > 1;
            attempt.calls = 1;
        }
        Box::new(
            smaller
                .into_iter()
                .chain(quiet)
                .chain(runs.then_some(singles)),
        )
    }
}

impl Case {
    /// The same case, with the route of every attempt changed. Only the
    /// demand that the leaf handler gets differs.
    pub(super) fn flipped(&self) -> Self {
        let mut case = self.clone();
        for attempt in case.keys.iter_mut().flat_map(|key| &mut key.attempts) {
            attempt.route = match attempt.route {
                Route::Normal => Route::Failure,
                Route::Failure => Route::Normal,
            };
        }
        case
    }
}

impl Key {
    fn arbitrary(g: &mut Gen, clean: bool) -> Self {
        let attempts = (0..=usize::from(u8::arbitrary(g) % 3))
            .map(|index| Attempt::arbitrary(g, clean, index == 0))
            .collect();
        Self {
            partition: usize::from(u8::arbitrary(g)) % PARTITIONS,
            attempts,
        }
    }
}

/// The script of one definition. Each limit of a clean script fits any two
/// members. A member holds at most [`CALLS`] records, and a record weighs at
/// most 3.
fn script(g: &mut Gen, clean: bool) -> Script {
    let rare = |g: &mut Gen| !clean && u8::arbitrary(g) % 4 == 0;
    let mut limit = |fits: usize| {
        let limit = NonZeroUsize::new(usize::from(u8::arbitrary(g) % 7));
        if clean {
            limit.and(NonZeroUsize::new(fits))
        } else {
            limit
        }
    };
    let (max_size, max_messages) = (limit(2 * CALLS * 3), limit(2 * CALLS));
    Script {
        pre_flushes: bool::arbitrary(g),
        max_size,
        max_messages,
        fails: rare(g).then(|| {
            *g.choose(&[Step::Open, Step::PreFlush, Step::Flush])
                .unwrap_or(&Step::Flush)
        }),
        late: rare(g),
    }
}

/// The `max_wait` of one definition.
fn max_wait(g: &mut Gen, clean: bool) -> Duration {
    if clean {
        Duration::from_millis(50) + millis(g, 200)
    } else {
        millis(g, 250)
    }
}

/// A duration of whole 50 ms steps up to `max` milliseconds.
fn millis(g: &mut Gen, max: u64) -> Duration {
    Duration::from_millis(u64::from(u8::arbitrary(g)) % (max / 50 + 1) * 50)
}

/// The share rule holds only for a case that the generator built to share.
/// A case built apart can have no failure and still share no flush. Here the
/// first definition has no `max_wait`, and the two keys join at different
/// times.
#[test]
fn a_case_built_apart_needs_no_shared_flush() -> Result<()> {
    let def = |pre_flushes| Script {
        pre_flushes,
        ..PLAIN
    };
    let key = |uses, work| Key {
        partition: 1,
        attempts: vec![Attempt {
            uses,
            poison: [false; 2],
            fails: false,
            calls: 1,
            work: Duration::from_millis(work),
            stage: Duration::from_millis(work.min(300)),
            status: StageStatus::Ready,
            route: Route::Normal,
            kind: Kind::Message,
            drop: None,
        }],
    };
    let case = Case {
        defs: [def(true), def(false)],
        max_waits: [Duration::ZERO, Duration::from_millis(250)],
        capacity: GROUP_CAPACITY,
        keys: vec![key([true, false], 350), key([true, true], 150)],
        close: None,
        revoke: None,
        joins: false,
    };
    let typed = isolation::<Typed>(case.clone());
    let erased = isolation::<Erased>(case);
    ensure!(
        !typed.is_failure() && !erased.is_failure(),
        "a case built apart failed"
    );
    Ok(())
}
