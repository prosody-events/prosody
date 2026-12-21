//! Which Kafka errors a read asks again after, and how long it waits first.

use super::super::read::{POLL, Window, ask_again, retried};
use color_eyre::Result;
use rdkafka::error::KafkaError;
use rdkafka::types::RDKafkaErrorCode;
use std::time::{Duration, Instant as WallInstant};
use tokio::runtime::Handle;
use tokio::sync::oneshot;
use tokio::task::spawn_blocking;
use tokio::time::{Instant, sleep};

/// A failed connection, a timeout, or no reachable broker proves nothing, so
/// a read asks again. Every other error ends the proof, from a poll and from
/// an offsets request alike.
#[test]
fn asks_again_only_after_errors_that_prove_nothing() {
    let again = [
        RDKafkaErrorCode::BrokerTransportFailure,
        RDKafkaErrorCode::Resolve,
        RDKafkaErrorCode::OperationTimedOut,
        RDKafkaErrorCode::RequestTimedOut,
        RDKafkaErrorCode::NetworkException,
        RDKafkaErrorCode::AllBrokersDown,
    ];
    let fail = [
        RDKafkaErrorCode::OffsetOutOfRange,
        RDKafkaErrorCode::UnknownTopicOrPartition,
        RDKafkaErrorCode::TopicAuthorizationFailed,
        RDKafkaErrorCode::InvalidMessage,
        RDKafkaErrorCode::Fail,
    ];
    let cases = again
        .into_iter()
        .map(|code| (code, true))
        .chain(fail.into_iter().map(|code| (code, false)));
    for (code, expected) in cases {
        for error in [
            KafkaError::MessageConsumption(code),
            KafkaError::MetadataFetch(code),
        ] {
            assert_eq!(retried(&error), expected, "{error:?}");
        }
    }
}

/// An error that a read asks again after can return at once. The read then
/// waits one poll interval, and asks again when that interval ends. The read
/// waits on a blocking thread, so the test waits there on the paused clock.
/// A wait of any other length, or no wait, changes the gap between requests.
#[tokio::test(start_paused = true)]
async fn waits_one_poll_interval_before_asking_again() -> Result<()> {
    let handle = Handle::current();
    let gaps = spawn_blocking(move || {
        let (answer, _receiver) = oneshot::channel();
        let window = Window {
            deadline: WallInstant::now() + Duration::from_hours(1),
            answer: &answer,
        };
        let mut asks = Vec::new();
        ask_again(
            &window,
            |_| {
                asks.push(Instant::now());
                match asks.len() {
                    1..=3 => Err(KafkaError::MetadataFetch(RDKafkaErrorCode::AllBrokersDown)),
                    _ => Ok(()),
                }
            },
            |pause| handle.block_on(sleep(pause)),
        )?;
        Ok::<_, KafkaError>(
            asks.iter()
                .zip(asks.iter().skip(1))
                .map(|(before, after)| after.duration_since(*before))
                .collect::<Vec<_>>(),
        )
    })
    .await??;

    // The timer of the paused clock rounds up to a millisecond.
    assert_eq!(gaps.len(), 3, "the read asked {} times", gaps.len() + 1);
    for gap in gaps {
        assert!(
            gap >= POLL,
            "the read asked again after {gap:?}, before one poll interval"
        );
        assert!(
            gap <= POLL + Duration::from_millis(1),
            "the read asked again after {gap:?}, later than one poll interval",
        );
    }
    Ok(())
}
