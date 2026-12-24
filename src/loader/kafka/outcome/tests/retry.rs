//! Kafka errors that permit the same read to continue.

use crate::Topic;
use crate::loader::kafka::worker::{poll_failed, retried};
use crate::loader::kafka::{ActiveRequests, PartitionState, Waiter};
use color_eyre::Result;
use rdkafka::error::KafkaError;
use rdkafka::types::RDKafkaErrorCode;
use smallvec::smallvec;
use std::collections::BTreeMap;
use std::sync::Arc;
use tokio::sync::oneshot::error::TryRecvError;
use tokio::sync::{Semaphore, oneshot};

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

/// A corrupt record on another partition must not discard a deferred message.
#[test]
fn an_unscoped_poll_error_cannot_reject_an_ordinary_load() -> Result<()> {
    let (tx, mut rx) = oneshot::channel();
    let permit = Arc::new(Semaphore::new(1)).try_acquire_owned()?;
    let mut active = ActiveRequests::<()>::default();
    active.insert(
        (Topic::from("deferred"), 1_i32),
        PartitionState {
            offsets: BTreeMap::from([(3_i64, smallvec![Waiter::Load { tx, permit }])]),
            pending_seek: Some(3),
        },
    );

    poll_failed(
        &mut active,
        &KafkaError::MessageConsumption(RDKafkaErrorCode::InvalidMessage),
    );
    assert!(matches!(rx.try_recv(), Err(TryRecvError::Empty)));
    Ok(())
}
