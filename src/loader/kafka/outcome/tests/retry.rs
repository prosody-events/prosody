//! Which Kafka errors a read asks again after, and how long it waits first.

use super::super::read::{POLL, Window, ask_again, retried};
use color_eyre::Result;
use color_eyre::eyre::OptionExt;
use rdkafka::error::KafkaError;
use rdkafka::types::RDKafkaErrorCode;
use std::time::{Duration, Instant};
use tokio::runtime::Handle;
use tokio::sync::mpsc::{self, UnboundedReceiver};
use tokio::sync::oneshot;
use tokio::task::spawn_blocking;
use tokio::time::{advance, sleep};

/// The least step of the timer of the paused clock.
const ONE_MS: Duration = Duration::from_millis(1);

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

/// What the read of a test did, in order.
#[derive(Debug, PartialEq)]
enum Step {
    Ask,
    Wait(Duration),
}

/// The next step of the read of a test.
async fn next(steps: &mut UnboundedReceiver<Step>) -> Result<Step> {
    steps.recv().await.ok_or_eyre("the read ended")
}

/// An error that a read asks again after can return at once. The read then
/// waits one poll interval before it asks again. The read runs on a blocking
/// thread, and the test moves the paused clock while the read waits.
#[tokio::test(start_paused = true)]
async fn waits_one_poll_interval_before_asking_again() -> Result<()> {
    let handle = Handle::current();
    let (asked, mut steps) = mpsc::unbounded_channel();
    let waited = asked.clone();
    let read = spawn_blocking(move || {
        let (answer, _receiver) = oneshot::channel();
        let window = Window {
            deadline: Instant::now() + Duration::from_hours(1),
            answer: &answer,
        };
        let mut asks = 0_u8;
        ask_again(
            &window,
            |_| {
                asks += 1_u8;
                let _ = asked.send(Step::Ask);
                if asks < 3_u8 {
                    Err(KafkaError::MetadataFetch(RDKafkaErrorCode::AllBrokersDown))
                } else {
                    Ok(())
                }
            },
            |pause| {
                // The deadline starts here, before the test sees the wait.
                let sleeping = sleep(pause);
                let _ = waited.send(Step::Wait(pause));
                handle.block_on(sleeping);
            },
        )
    });

    assert_eq!(next(&mut steps).await?, Step::Ask);
    for _ in 0_u8..2_u8 {
        assert_eq!(
            next(&mut steps).await?,
            Step::Wait(POLL),
            "the read asked again before one poll interval passed",
        );
        advance(POLL.saturating_sub(ONE_MS)).await;
        assert!(
            steps.try_recv().is_err(),
            "the read asked again before one poll interval passed",
        );
        advance(ONE_MS).await;
        assert_eq!(
            next(&mut steps).await?,
            Step::Ask,
            "the read did not ask again after one poll interval",
        );
    }
    assert_eq!(read.await??, Some(()));
    Ok(())
}
