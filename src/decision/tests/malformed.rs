//! Malformed decisions whose bytes have valid lengths.
//!
//! Each value is a valid decision with one defect in a last run of a known
//! layout. Every count and length of the bytes stays valid, so only the
//! checks of the codec can reject them.

use super::*;
use bytes::Bytes;

/// The offsets of the fields of [`last_run`] in its encoding.
mod at {
    /// The key.
    pub(super) const KEY: usize = 4;
    /// The source discriminant.
    pub(super) const SOURCE: usize = 5;
    /// The timer type of the fired timer.
    pub(super) const TIMER_TYPE: usize = 6;
    /// The reload discriminant.
    pub(super) const RELOAD: usize = 15;
    /// The stage discriminant.
    pub(super) const STAGE: usize = 16;
    /// The state type of the collection.
    pub(super) const STATE_TYPE: usize = 37;
    /// The collection name.
    pub(super) const NAME: usize = 42;
    /// The destination index of the second output.
    pub(super) const SECOND: usize = 80;
}

/// A defect of one malformed decision.
#[derive(Clone, Copy, Debug)]
enum Defect {
    /// A defect of the decision, which construction also rejects.
    Value(Invariant),
    /// A defect of the bytes, which only the decoder sees.
    Bytes(Field),
}

/// A broken invariant of a decision.
#[derive(Clone, Copy, Debug)]
enum Invariant {
    /// The decision has no runs.
    Empty,
    /// The last run is staged with no collections.
    Collections,
    /// The last run has no outputs.
    Outputs,
    /// The first output of the last run has this negative partition.
    Partition(Partition),
    /// The first output of the last run has this negative offset.
    Offset(Offset),
    /// The second output has the topic name of the first and another id.
    TopicIds,
}

/// A corrupt field of the last run.
#[derive(Clone, Copy, Debug)]
enum Field {
    /// The source has this unknown discriminant.
    Source(u8),
    /// The fired timer has this unknown timer type.
    TimerType(i8),
    /// The reload has this unknown discriminant.
    Reload(u8),
    /// The stage has this unknown discriminant.
    Stage(u8),
    /// The collection has this unknown state type.
    StateType(i8),
    /// The collection name starts with a space.
    Name,
    /// The key is not UTF-8.
    Text,
    /// The second output names a destination this far past the list.
    Destination(u32),
    /// The second output names the destination of the first, so the list
    /// holds a destination that no output uses.
    DestinationList,
}

/// A malformed decision: a valid decision, then [`last_run`] with one
/// defect.
#[derive(Clone, Debug)]
pub(in crate::decision) struct Malformed {
    decision: Decision,
    last: Run,
    defect: Defect,
}

/// How a malformed decision is malformed.
pub(in crate::decision) enum Damage {
    /// The decision breaks an invariant. [`Decision::new`] and the decoder
    /// reject it with this error.
    Value(Decision, InvalidDecision),
    /// The bytes have a defect that only the decoder sees.
    Bytes(Bytes, DecodeError),
}

impl Arbitrary for Malformed {
    fn arbitrary(g: &mut Gen) -> Self {
        let defect = match below(g, 15) {
            0 => Defect::Value(Invariant::Empty),
            1 => Defect::Value(Invariant::Collections),
            2 => Defect::Value(Invariant::Partition(
                Partition::arbitrary(g) | Partition::MIN,
            )),
            3 => Defect::Value(Invariant::Offset(Offset::arbitrary(g) | Offset::MIN)),
            4 => Defect::Value(Invariant::TopicIds),
            5 => Defect::Bytes(Field::Source(tag(g, 2))),
            6 => Defect::Bytes(Field::TimerType(invalid(g, 4))),
            7 => Defect::Bytes(Field::Reload(tag(g, 3))),
            8 => Defect::Bytes(Field::Stage(tag(g, 2))),
            9 => Defect::Bytes(Field::StateType(invalid(g, 2))),
            10 => Defect::Bytes(Field::Name),
            11 => Defect::Bytes(Field::Text),
            12 => Defect::Bytes(Field::Destination(u32::arbitrary(g))),
            13 => Defect::Bytes(Field::DestinationList),
            _ => Defect::Value(Invariant::Outputs),
        };
        Self {
            decision: Decision::arbitrary(g),
            last: last_run(g),
            defect,
        }
    }

    /// Shrinks the valid part.
    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        let (last, defect) = (self.last.clone(), self.defect);
        Box::new(self.decision.shrink().map(move |decision| Self {
            decision,
            last: last.clone(),
            defect,
        }))
    }
}

impl Malformed {
    /// The defect as a decision value, or as bytes.
    pub(in crate::decision) fn damage(self) -> Damage {
        let Self {
            mut decision,
            mut last,
            defect,
        } = self;
        let field = match defect {
            Defect::Value(Invariant::Empty) => {
                decision.runs.clear();
                return Damage::Value(decision, InvalidDecision::Empty);
            }
            Defect::Value(invariant) => {
                let error = break_invariant(&mut last, invariant);
                decision.runs.push(last);
                return Damage::Value(decision, error);
            }
            Defect::Bytes(field) => field,
        };

        decision.runs.push(last);
        let mut bytes = decision.encode().to_vec();
        let start = bytes.len() - decision.runs.last().map_or(0, Run::encoded_len);
        let mut set = |offset: usize, value: &[u8]| {
            bytes[start + offset..start + offset + value.len()].copy_from_slice(value);
        };
        let error = match field {
            Field::Source(tag) => {
                set(at::SOURCE, &[tag]);
                DecodeError::Tag("source", tag)
            }
            Field::TimerType(raw) => {
                set(at::TIMER_TYPE, &raw.to_be_bytes());
                DecodeError::Tag("timer type", raw.cast_unsigned())
            }
            Field::Reload(tag) => {
                set(at::RELOAD, &[tag]);
                DecodeError::Tag("reload", tag)
            }
            Field::Stage(tag) => {
                set(at::STAGE, &[tag]);
                DecodeError::Tag("stage", tag)
            }
            Field::StateType(raw) => {
                set(at::STATE_TYPE, &raw.to_be_bytes());
                DecodeError::Tag("state type", raw.cast_unsigned())
            }
            Field::Name => {
                set(at::NAME, b" ");
                DecodeError::Name
            }
            Field::Text => {
                set(at::KEY, &[0xFF]);
                DecodeError::Text
            }
            Field::Destination(extra) => {
                let index = (decision.destinations().len() as u32).saturating_add(extra);
                set(at::SECOND, &index.to_be_bytes());
                DecodeError::Destination(index)
            }
            Field::DestinationList => {
                // The two new topics of the last run end the list.
                let index = decision.destinations().len() as u32 - 2;
                set(at::SECOND, &index.to_be_bytes());
                DecodeError::DestinationList
            }
        };
        Damage::Bytes(bytes.into(), error)
    }

    /// The malformed bytes, and the error that the decoder returns for them.
    pub(in crate::decision) fn bytes(self) -> (Bytes, DecodeError) {
        match self.damage() {
            Damage::Value(decision, invalid) => (decision.encode(), DecodeError::Invalid(invalid)),
            Damage::Bytes(bytes, error) => (bytes, error),
        }
    }
}

/// Breaks `invariant` in `last`, and returns the error that it causes.
/// [`Invariant::Empty`] needs the whole decision, so the caller breaks it.
fn break_invariant(last: &mut Run, invariant: Invariant) -> InvalidDecision {
    let [first, second] = &mut last.outputs[..] else {
        return InvalidDecision::Empty;
    };
    match invariant {
        Invariant::Empty => InvalidDecision::Empty,
        Invariant::Collections => {
            last.stage = Stage::Staged {
                id: StageId::from_uuid(Uuid::nil()),
                collections: Vec::new().into(),
            };
            InvalidDecision::Collections
        }
        Invariant::Outputs => {
            last.outputs.clear();
            InvalidDecision::Outputs
        }
        Invariant::Partition(partition) => {
            first.partition = partition;
            InvalidDecision::Coordinate {
                partition,
                offset: first.offset,
            }
        }
        Invariant::Offset(offset) => {
            first.offset = offset;
            InvalidDecision::Coordinate {
                partition: first.partition,
                offset,
            }
        }
        Invariant::TopicIds => {
            second.destination = Destination {
                name: first.destination.name,
                id: TopicId::from(Uuid::from_u128(!first.destination.id.0.as_u128())),
            };
            InvalidDecision::TopicIds(first.destination.name)
        }
    }
}

/// A valid run of a known layout: the key `k`, a fired timer with no reload,
/// a stage of the collection `cc`, and two outputs to two new topics.
fn last_run(g: &mut Gen) -> Run {
    let output = |name: &str, g: &mut Gen| Output {
        destination: Destination {
            name: Topic::from(name),
            id: TopicId::from(uuid(g)),
        },
        partition: Partition::arbitrary(g) & Partition::MAX,
        offset: Offset::arbitrary(g) & Offset::MAX,
        record: RecordFingerprint(u128::arbitrary(g)),
    };
    let collections = StateName::try_new("cc").map(|name| (StateType::Application, name));
    Run {
        key: "k".into(),
        source: Source::Timer {
            fired: timer(g),
            reload: None,
        },
        stage: Stage::Staged {
            id: StageId::from_uuid(uuid(g)),
            collections: collections.into_iter().collect(),
        },
        outputs: vec![output("y", g), output("z", g)],
    }
}

/// A discriminant of `min` or more.
fn tag(g: &mut Gen, min: u8) -> u8 {
    min + u8::arbitrary(g) % (u8::MAX - min + 1)
}

/// A value of `i8` outside the valid range `0..valid`.
fn invalid(g: &mut Gen, valid: i8) -> i8 {
    let raw = i8::arbitrary(g);
    if (0..valid).contains(&raw) {
        raw - valid
    } else {
        raw
    }
}
