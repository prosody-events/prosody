//! The frozen bytes of format 2.

use super::*;

/// The frozen encoding of [`decision`], one field for each line.
const FROZEN: &str = concat!(
    "02",                               // format 2
    "0000000000000000000000000000ba7c", // batch
    "6b49d200",                         // deadline
    "00000001",                         // version length
    "31",                               // version
    "00000002",                         // destination count
    "00000000000000000000000000007001", // destination 0 topic id
    "00000006",                         // destination 0 name length
    "6f7264657273",                     // destination 0 name
    "00000000000000000000000000007002", // destination 1 topic id
    "00000005",                         // destination 1 name length
    "6175646974",                       // destination 1 name
    "00000005",                         // run count
    "00000002",                         // run 0 key length
    "6b31",                             // run 0 key
    "00",                               // run 0 source
    "00000003",                         // completed count
    "000000000000000000000000000000a1", // completed 0
    "000000000000000000000000000000a2", // completed 1
    "000000000000000000000000000000a3", // completed 2
    "01",                               // run 0 stage
    "0000000000000000000000000000005a", // stage id
    "00000002",                         // collection count
    "00",                               // state type
    "00000004",                         // collection 0 length
    "63617274",                         // collection 0
    "00",                               // state type
    "00000006",                         // collection 1 length
    "746f74616c73",                     // collection 1
    "00000002",                         // run 0 output count
    "00000000",                         // destination
    "00000000",                         // partition
    "000000000000002a",                 // offset
    "8d1b58c27df83bf1d7bff3191c74e56b", // fingerprint
    "00000000",                         // destination
    "00000000",                         // partition
    "000000000000002b",                 // offset
    "5272b5bb41fc9e971483e9890a8d581a", // fingerprint
    "00000002",                         // run 1 key length
    "6b32",                             // run 1 key
    "01",                               // run 1 source
    "016553f10000000007",               // fired timer
    "01",                               // reload
    "000000000000000000000000000000b1", // reload dedup id
    "00",                               // run 1 stage
    "00000001",                         // run 1 output count
    "00000001",                         // destination
    "00000003",                         // partition
    "0000000000000009",                 // offset
    "75dd83da92d33e1c9a1acb6b0b2c0f25", // fingerprint
    "00000002",                         // run 2 key length
    "6b33",                             // run 2 key
    "01",                               // run 2 source
    "026553f164ffffffff",               // fired timer
    "02",                               // reload
    "006553f0ff00000005",               // reload timer
    "01",                               // run 2 stage
    "0000000000000000000000000000005b", // stage id
    "00000001",                         // collection count
    "00",                               // state type
    "00000007",                         // collection 0 length
    "636c6561726564",                   // collection 0
    "00000001",                         // run 2 output count
    "00000000",                         // destination
    "00000001",                         // partition
    "0000000000000000",                 // offset
    "9dedec5445c3c687f7b6b4f904944796", // fingerprint
    "00000002",                         // run 3 key length
    "6b34",                             // run 3 key
    "01",                               // run 3 source
    "006553f1c800000000",               // fired timer
    "00",                               // reload
    "00",                               // run 3 stage
    "00000001",                         // run 3 output count
    "00000000",                         // destination
    "00000004",                         // partition
    "0000000000000005",                 // offset
    "ba70dcf75d4411e89e720dba81623bd1", // fingerprint
    "00000002",                         // run 4 key length
    "6b35",                             // run 4 key
    "00",                               // run 4 source
    "00000000",                         // completed count
    "00",                               // run 4 stage
    "00000001",                         // run 4 output count
    "00000001",                         // destination
    "00000002",                         // partition
    "7fffffffffffffff",                 // offset
    "3a3bce7a3b630e7bba63e6e7b485ab05", // fingerprint
);

/// Durable segment rows store this encoding. Never change a literal to match
/// new output: a new format needs a new format byte and its own fixture.
#[test]
fn decision_format_2_frozen() -> Result<()> {
    let decision = decision()?;
    let bytes = decision.encode();
    assert_eq!(hex(&bytes), FROZEN, "the encoding changed");
    assert_eq!(
        Decision::decode(bytes, Limits::DEFAULT)?,
        decision,
        "the decoding changed"
    );
    Ok(())
}

/// A decision that uses each source, reload, and stage discriminant: a run of
/// messages with two collections, a clean timer run with a deferred message,
/// a timer run with a deferred timer and a collection with only clears, a
/// timer run with no reload, and a run of a context commit in its first call,
/// with no completed call. Two outputs repeat one key.
fn decision() -> Result<Decision> {
    let orders = Destination {
        name: Topic::from("orders"),
        id: TopicId::from(Uuid::from_u128(0x7001)),
    };
    let audit = Destination {
        name: Topic::from("audit"),
        id: TopicId::from(Uuid::from_u128(0x7002)),
    };
    let staged = |id, names: &[&str]| -> Result<Stage> {
        let collections = names
            .iter()
            .map(|name| Ok((StateType::Application, StateName::try_new(name)?)))
            .collect::<Result<Vec<_>>>()?;
        Ok(Stage::Staged {
            id: StageId::from_uuid(Uuid::from_u128(id)),
            collections: collections.into(),
        })
    };

    let runs = vec![
        Run {
            key: "k1".into(),
            source: Source::Messages(
                [0xA1, 0xA2, 0xA3]
                    .map(|id| MessageMarker::new(Uuid::from_u128(id)))
                    .into(),
            ),
            stage: staged(0x5A, &["cart", "totals"])?,
            outputs: vec![
                output(orders, 0, 42, "event-1"),
                output(orders, 0, 43, "event-2"),
            ],
        },
        Run {
            key: "k2".into(),
            source: Source::Timer {
                fired: event(TimerType::DeferredMessage, 1_700_000_000, 7),
                reload: Some(Reload::Message(MessageMarker::new(Uuid::from_u128(0xB1)))),
            },
            stage: Stage::Clean,
            outputs: vec![output(audit, 3, 9, "event-3")],
        },
        Run {
            key: "k3".into(),
            source: Source::Timer {
                fired: event(TimerType::DeferredTimer, 1_700_000_100, -1),
                reload: Some(Reload::Timer(event(
                    TimerType::Application,
                    1_699_999_999,
                    5,
                ))),
            },
            stage: staged(0x5B, &["cleared"])?,
            outputs: vec![output(orders, 1, 0, "event-4")],
        },
        Run {
            key: "k4".into(),
            source: Source::Timer {
                fired: event(TimerType::Application, 1_700_000_200, 0),
                reload: None,
            },
            stage: Stage::Clean,
            outputs: vec![output(orders, 4, 5, "event-6")],
        },
        Run {
            key: "k5".into(),
            source: Source::Messages(Vec::new()),
            stage: Stage::Clean,
            outputs: vec![output(audit, 2, Offset::MAX, "event-5")],
        },
    ];
    Ok(Decision::new(
        BatchId(Uuid::from_u128(0xBA7C)),
        "1".into(),
        CompactDateTime::from(1_800_000_000),
        runs,
        Limits::DEFAULT,
    )?)
}

/// An output whose fingerprint is that of `record`.
fn output(destination: Destination, partition: Partition, offset: Offset, record: &str) -> Output {
    Output {
        destination,
        partition,
        offset,
        record: RecordFingerprint::from(&RecordId::from(record)),
    }
}

/// A timer event at `time`, in epoch seconds.
fn event(timer_type: TimerType, time: u32, tag: i32) -> TimerEventRef {
    TimerEventRef::new(timer_type, CompactDateTime::from(time), tag)
}
