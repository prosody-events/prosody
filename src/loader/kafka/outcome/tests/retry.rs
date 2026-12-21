//! Which Kafka errors a read asks again after.

use super::super::read::retried;
use rdkafka::error::KafkaError;
use rdkafka::types::RDKafkaErrorCode;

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
