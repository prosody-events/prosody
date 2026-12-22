//! Tests of the decision codec: the frozen bytes, the round trip, the
//! limits, and the rejection of damaged bytes.

use super::*;
use crate::decision::limits::Limits;
use crate::timers::TimerType;
use color_eyre::Result;
use color_eyre::eyre::ensure;
use malformed::{Damage, Malformed};
use quickcheck::{Arbitrary, Gen};
use quickcheck_macros::quickcheck;
use smallvec::smallvec;
use strum::VariantArray;

mod fixture;
mod limits;
pub(in crate::decision) mod malformed;

impl Arbitrary for Decision {
    fn arbitrary(g: &mut Gen) -> Self {
        // A distinct first character keeps each name distinct.
        let destinations: Vec<Destination> = (0..=below(g, 3))
            .map(|index| Destination {
                name: Topic::from(&*format!("{index}{}", String::arbitrary(g))),
            })
            .collect();
        Self {
            batch: BatchId(uuid(g)),
            version: String::arbitrary(g).into(),
            deadline: CompactDateTime::from(u32::arbitrary(g)),
            runs: (0..=below(g, 3)).map(|_| run(g, &destinations)).collect(),
        }
    }

    /// Removes one run at a time, and keeps at least one.
    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        let decision = self.clone();
        let removable = if self.runs.len() > 1 {
            self.runs.len()
        } else {
            0
        };
        Box::new((0..removable).map(move |index| {
            let mut smaller = decision.clone();
            smaller.runs.remove(index);
            smaller
        }))
    }
}

/// A valid decision passes [`Decision::new`]. Its encoding has the planned
/// size of its header, destinations and runs, and it decodes to the same
/// decision. Each strict prefix and each longer encoding is corrupt. A later
/// format is unsupported, and an earlier format is corrupt. Construction and
/// decoding reject a decision that breaks an invariant with the same error, and
/// decoding rejects each corrupt field.
#[quickcheck]
fn prop_codec(decision: Decision, malformed: Malformed) -> Result<()> {
    ensure!(
        rebuild(&decision, Limits::DEFAULT)? == Ok(decision.clone()),
        "rejected"
    );
    let bytes = decision.encode();
    let destinations: usize = decision
        .destinations()
        .iter()
        .map(Destination::encoded_len)
        .sum();
    let runs: usize = decision.runs().iter().map(Run::encoded_len).sum();
    let planned = Decision::header_len(decision.version()) + destinations + runs;
    ensure!(
        bytes.len() == planned,
        "the planned size {planned} is not {}",
        bytes.len()
    );

    for end in 0..bytes.len() {
        let prefix = Decision::decode(bytes.slice(..end), Limits::DEFAULT);
        ensure!(prefix.is_err(), "a prefix of {end} bytes decoded");
    }
    let mut longer = bytes.to_vec();
    longer.push(0);
    ensure!(Decision::decode(longer.into(), Limits::DEFAULT) == Err(DecodeError::Trailing(1)));
    let mut later = bytes.to_vec();
    later[0] += 1;
    let format = later[0];
    ensure!(
        Decision::decode(later.into(), Limits::DEFAULT) == Err(DecodeError::Unsupported(format))
    );
    for format in [0, bytes[0] - 1] {
        let mut earlier = bytes.to_vec();
        earlier[0] = format;
        ensure!(
            Decision::decode(earlier.into(), Limits::DEFAULT) == Err(DecodeError::Unknown(format))
        );
    }

    ensure!(
        Decision::decode(bytes, Limits::DEFAULT) == Ok(decision),
        "round trip mismatch"
    );

    match malformed.damage() {
        Damage::Value(invalid, error) => {
            let rebuilt = rebuild(&invalid, Limits::DEFAULT)?;
            ensure!(rebuilt == Err(error), "{invalid:?} gave {rebuilt:?}");
        }
        Damage::Bytes(bytes, error) => {
            let decoded = Decision::decode(bytes, Limits::DEFAULT);
            ensure!(decoded == Err(error), "decoded {decoded:?}, not {error:?}");
        }
    }
    Ok(())
}

/// Each new batch gets a fresh random `UUIDv4`, so two batches never share
/// an identity.
#[test]
fn new_batches_have_distinct_ids() {
    let (first, second) = (BatchId::new(), BatchId::new());
    assert_eq!(first.0.get_version_num(), 4, "the version of the id");
    assert_ne!(first, second, "two batches share an id");
}

/// The smallest run has no outputs, so construction and decoding both reject
/// it as invalid. The decoder does not report its short bytes as truncated.
#[test]
fn smallest_run_without_outputs_is_invalid() -> Result<()> {
    let decision = Decision {
        batch: BatchId(Uuid::nil()),
        version: "".into(),
        deadline: CompactDateTime::from(0_u32),
        runs: smallvec![Run {
            key: "".into(),
            source: Source::Messages(SmallVec::new()),
            stage: Stage::Clean,
            outputs: SmallVec::new(),
        }],
    };
    let rebuilt = rebuild(&decision, Limits::DEFAULT)?;
    ensure!(
        rebuilt == Err(InvalidDecision::Outputs),
        "rebuilt as {rebuilt:?}"
    );
    Ok(())
}

/// Builds `decision` again with [`Decision::new`] under `limits`, and
/// decodes its encoding under `limits`. Both paths must give the same result,
/// except that a decision over the call limit is incompatible for the
/// decoder.
fn rebuild(decision: &Decision, limits: Limits) -> Result<Result<Decision, InvalidDecision>> {
    let built = Decision::new(
        decision.batch(),
        decision.version.clone(),
        decision.deadline(),
        decision.runs().into(),
        limits,
    );
    let decoded = Decision::decode(decision.encode(), limits);
    ensure!(
        decoded
            == built.clone().map_err(|error| match error {
                InvalidDecision::Over(over) => DecodeError::Incompatible(over),
                error => DecodeError::Invalid(error),
            }),
        "construction returned {built:?}, decoding returned {decoded:?}"
    );
    Ok(built)
}

/// A number below `bound`.
fn below(g: &mut Gen, bound: usize) -> usize {
    usize::arbitrary(g) % bound
}

fn uuid(g: &mut Gen) -> Uuid {
    Uuid::from_u128(u128::arbitrary(g))
}

fn run(g: &mut Gen, destinations: &[Destination]) -> Run {
    Run {
        key: String::arbitrary(g).into(),
        source: source(g),
        stage: stage(g),
        outputs: (0..=below(g, 3))
            .map(|_| Output {
                destination: destinations[below(g, destinations.len())],
                partition: Partition::arbitrary(g) & Partition::MAX,
                offset: Offset::arbitrary(g) & Offset::MAX,
                record: RecordFingerprint(u128::arbitrary(g)),
            })
            .collect(),
    }
}

fn source(g: &mut Gen) -> Source {
    if bool::arbitrary(g) {
        let completed = (0..below(g, 4)).map(|_| MessageMarker::new(uuid(g)));
        return Source::Messages(completed.collect());
    }
    let fired = timer(g);
    let reload = match below(g, 3) {
        0 => None,
        1 => Some(Reload::Message(MessageMarker::new(uuid(g)))),
        _ => Some(Reload::Timer(timer(g))),
    };
    Source::Timer { fired, reload }
}

fn stage(g: &mut Gen) -> Stage {
    if bool::arbitrary(g) {
        return Stage::Clean;
    }
    let mut collections = Vec::new();
    for _ in 0..=below(g, 2) {
        let state_type = if bool::arbitrary(g) {
            StateType::Application
        } else {
            StateType::Framework
        };
        // The prefix keeps the trimmed name nonempty, so `try_new` accepts it.
        let name = StateName::try_new(format!("c{}", String::arbitrary(g)));
        collections.extend(name.map(|name| (state_type, name)));
    }
    Stage::Staged {
        id: StageId::from_uuid(uuid(g)),
        collections: collections.into(),
    }
}

fn timer(g: &mut Gen) -> TimerEventRef {
    let timer_type = *g
        .choose(TimerType::VARIANTS)
        .unwrap_or(&TimerType::Application);
    TimerEventRef::new(
        timer_type,
        CompactDateTime::from(u32::arbitrary(g)),
        i32::arbitrary(g),
    )
}

/// The lower-case hex text of `bytes`.
fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    bytes
        .iter()
        .flat_map(|byte| {
            [
                DIGITS[usize::from(byte >> 4_u8)],
                DIGITS[usize::from(byte & 15_u8)],
            ]
        })
        .map(char::from)
        .collect()
}
