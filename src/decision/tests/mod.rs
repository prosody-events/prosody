//! Tests of the decision codec: the frozen bytes, the round trip, the
//! rejection of damaged bytes, and the separation of segment keys from
//! message ids.

use super::*;
use crate::consumer::middleware::deduplication::dedup_uuid;
use crate::timers::TimerType;
use color_eyre::Result;
use color_eyre::eyre::ensure;
use malformed::{Damage, Malformed};
use quickcheck::{Arbitrary, Gen};
use quickcheck_macros::quickcheck;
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
                id: TopicId::from(uuid(g)),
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

/// A valid decision passes [`Decision::new`]. Its encoding has the size that
/// the byte limit checks, and it decodes to the same decision. Each strict
/// prefix and each longer encoding is corrupt. A later format is unsupported,
/// and an earlier format is corrupt. Construction and decoding reject a
/// decision that breaks an invariant with the same error, and decoding rejects
/// each corrupt field.
#[quickcheck]
fn prop_codec(decision: Decision, malformed: Malformed) -> Result<()> {
    ensure!(rebuild(&decision)? == Ok(decision.clone()), "rejected");
    let bytes = decision.encode();
    let size = decision.size(&decision.destinations());
    ensure!(bytes.len() == size, "size mismatch");

    for end in 0..bytes.len() {
        let prefix = Decision::decode(bytes.slice(..end));
        ensure!(prefix.is_err(), "a prefix of {end} bytes decoded");
    }
    let mut longer = bytes.to_vec();
    longer.push(0);
    ensure!(Decision::decode(longer.into()) == Err(DecodeError::Trailing(1)));
    let mut later = bytes.to_vec();
    later[0] += 1;
    let format = later[0];
    ensure!(Decision::decode(later.into()) == Err(DecodeError::Unsupported(format)));
    for format in [0, bytes[0] - 1] {
        let mut earlier = bytes.to_vec();
        earlier[0] = format;
        ensure!(Decision::decode(earlier.into()) == Err(DecodeError::Unknown(format)));
    }

    ensure!(
        Decision::decode(bytes) == Ok(decision),
        "round trip mismatch"
    );

    match malformed.damage() {
        Damage::Value(invalid, error) => {
            let rebuilt = rebuild(&invalid)?;
            ensure!(rebuilt == Err(error), "{invalid:?} gave {rebuilt:?}");
        }
        Damage::Bytes(bytes, error) => {
            let decoded = Decision::decode(bytes);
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

/// A segment key is a `UUIDv5` and a message dedup id is a `UUIDv8`, so the
/// two never share a row of the deduplication table.
#[quickcheck]
fn prop_segment_keys_never_meet_message_ids(
    topic: String,
    partition: Partition,
    group: String,
    key: String,
    offset: Offset,
) -> bool {
    let group: Arc<str> = group.into();
    let key = key.into_bytes();
    let message = dedup_uuid("1", &group, &topic, partition, &key, None, offset);
    let segment = SegmentKey::new(Topic::from(topic.into_boxed_str()), partition, &group);
    segment.0.get_version_num() == 5 && message.get_version_num() == 8
}

/// Builds `decision` again with [`Decision::new`], and decodes its encoding.
/// Both paths must give the same result.
fn rebuild(decision: &Decision) -> Result<Result<Decision, InvalidDecision>> {
    let built = Decision::new(
        decision.batch(),
        decision.version.clone(),
        decision.deadline(),
        decision.runs().to_vec(),
    );
    let decoded = Decision::decode(decision.encode());
    ensure!(
        decoded == built.clone().map_err(DecodeError::Invalid),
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
