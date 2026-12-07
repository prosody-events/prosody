//! The scripts of the lane property: keys over partitions, their attempts,
//! and the events that cut a run short.

use super::PLACES;
use crate::batch::tests::probe::{Script, Step};
use crate::batch::tests::vote;
use crate::consumer::DemandType;
use crate::state::session::StageVote;
use quickcheck::{Arbitrary, Gen};
use std::time::Duration;

/// The partitions of a case.
pub(super) const PARTITIONS: usize = 3;

/// One run of the lane property.
#[derive(Clone, Debug)]
pub(super) struct Case {
    pub(super) defs: [Script; 2],
    pub(super) lingers: [Duration; 2],
    pub(super) places: usize,
    pub(super) keys: Vec<Key>,
    /// When the subscription closes its lanes. `None` closes them after the
    /// last attempt.
    pub(super) close: Option<Duration>,
    /// The partition that a rebalance revokes, and when.
    pub(super) revoke: Option<(usize, Duration)>,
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
    /// The time of the handler call.
    pub(super) work: Duration,
    /// The time of the keyed-state stage.
    pub(super) stage: Duration,
    pub(super) vote: StageVote,
    pub(super) route: Route,
    /// When the attempt's future drops, from its start.
    pub(super) drop: Option<Duration>,
}

/// How an attempt reached its handler.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Route {
    /// A first attempt that the key's queue did not hold.
    Normal,
    /// An attempt after a failure.
    Failure,
    /// An attempt whose caller waits for a response.
    Response,
    /// An attempt that waited in its key's queue.
    Queued,
}

impl Case {
    /// Whether no step, event, or rule keeps the first attempts of the keys
    /// from sharing flushes.
    pub(super) fn clean(&self) -> bool {
        self.places == PLACES
            && self.close.is_none()
            && self.revoke.is_none()
            && self.defs.iter().all(|def| def.fails.is_none() && !def.late)
            && self.keys.iter().all(|key| {
                key.attempts.iter().all(|attempt| {
                    attempt.drop.is_none()
                        && attempt.poison == [false; 2]
                        && !attempt.fails
                        && attempt.vote == StageVote::Ready
                })
            })
    }

    /// Whether no member can leave a group object after its factory made it.
    pub(super) fn settled(&self) -> bool {
        self.close.is_none()
            && self.revoke.is_none()
            && self
                .keys
                .iter()
                .all(|key| key.attempts.iter().all(|attempt| attempt.drop.is_none()))
    }
}

impl Attempt {
    /// Whether the attempt succeeds when its key runs alone.
    pub(super) fn model(&self, defs: &[Script; 2]) -> bool {
        if self.fails || (0..2).any(|def| self.uses[def] && self.poison[def]) {
            return false;
        }
        match self.vote {
            StageVote::Ready => true,
            StageVote::Rejected => (0..2).all(|def| !self.uses[def] || !defs[def].prepares),
            StageVote::Abandoned => false,
        }
    }

    /// Whether the objects of the attempt may join a lane.
    pub(super) fn eligible(&self) -> bool {
        self.route == Route::Normal
    }

    /// The demand of the attempt.
    pub(super) fn demand(&self) -> DemandType {
        if self.route == Route::Failure {
            DemandType::Failure { retry: 1 }
        } else {
            DemandType::Normal
        }
    }

    fn arbitrary(g: &mut Gen, clean: bool, first: bool) -> Self {
        let rare = |g: &mut Gen| !clean && u8::arbitrary(g) % 6 == 0;
        let routes = [
            Route::Normal,
            Route::Normal,
            Route::Normal,
            Route::Normal,
            Route::Normal,
            Route::Failure,
            Route::Response,
            Route::Queued,
        ];
        let eligible = clean && first;
        Self {
            uses: if eligible {
                [true, true]
            } else {
                [bool::arbitrary(g), bool::arbitrary(g)]
            },
            poison: [rare(g), rare(g)],
            fails: rare(g),
            work: if eligible {
                Duration::ZERO
            } else {
                millis(g, 750)
            },
            stage: millis(g, 300),
            vote: if clean { StageVote::Ready } else { vote(g) },
            route: if eligible {
                Route::Normal
            } else {
                *g.choose(&routes).unwrap_or(&Route::Normal)
            },
            drop: rare(g).then(|| millis(g, 1_200)),
        }
    }
}

impl Arbitrary for Case {
    /// A quarter of the cases are clean. An eighth are clean except that the
    /// first attempt poisons one definition, and the other definition
    /// prepares. That attempt fails phase 1 while its prepared object waits
    /// in a lane with the work of other keys. Another eighth are clean except
    /// that the group of one definition prepares and then fails its flush. So
    /// each member prepares and flushes alone in its phase 2.
    fn arbitrary(g: &mut Gen) -> Self {
        let kind = u8::arbitrary(g) % 8;
        let clean = kind < 4;
        let mut keys: Vec<Key> = (0..2 + usize::from(u8::arbitrary(g) % 7))
            .map(|_| Key::arbitrary(g, clean))
            .collect();
        let mut defs = [script(g, clean), script(g, clean)];
        let lingers = [linger(g, clean), linger(g, clean)];
        let def = usize::from(bool::arbitrary(g));
        if kind == 2 {
            keys[0].attempts[0].poison[def] = true;
            defs[1 - def].prepares = true;
        }
        if kind == 3 {
            defs[def].prepares = true;
            defs[def].fails = Some(Step::Flush);
        }
        let rare = |g: &mut Gen| !clean && u8::arbitrary(g) % 5 == 0;
        Self {
            defs,
            lingers,
            places: if clean {
                PLACES
            } else {
                *g.choose(&[0, 1, 2, 3, 3, PLACES, PLACES, PLACES])
                    .unwrap_or(&2)
            },
            keys,
            close: rare(g).then(|| millis(g, 1_500)),
            revoke: rare(g).then(|| (usize::from(u8::arbitrary(g)) % PARTITIONS, millis(g, 1_500))),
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
        Box::new(smaller.into_iter().chain(quiet))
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

/// The script of one definition.
fn script(g: &mut Gen, clean: bool) -> Script {
    let rare = |g: &mut Gen| !clean && u8::arbitrary(g) % 4 == 0;
    Script {
        prepares: bool::arbitrary(g),
        threshold: 1 + usize::from(u8::arbitrary(g) % 6),
        fails: rare(g).then(|| {
            *g.choose(&[Step::Open, Step::PreFlush, Step::Flush])
                .unwrap_or(&Step::Flush)
        }),
        late: rare(g),
    }
}

/// The linger of one definition.
fn linger(g: &mut Gen, clean: bool) -> Duration {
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
