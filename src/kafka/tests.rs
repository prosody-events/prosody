use super::{CONNECTION_FAILURE, base_config, error_level, line_level};
use crate::admin::AdminConfiguration;
use crate::consumer::ConsumerConfiguration;
use crate::producer::ProducerConfiguration;
use crate::test_util::kafka::near_bound;
use color_eyre::Result;
use quickcheck_macros::quickcheck;
use rdkafka::config::RDKafkaLogLevel;
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use std::time::Duration;
use tracing::Level;
use validator::Validate;

/// Every librdkafka level with the level that rdkafka's default context uses.
const DEFAULT_LEVELS: [(RDKafkaLogLevel, Level); 8] = [
    (RDKafkaLogLevel::Emerg, Level::ERROR),
    (RDKafkaLogLevel::Alert, Level::ERROR),
    (RDKafkaLogLevel::Critical, Level::ERROR),
    (RDKafkaLogLevel::Error, Level::ERROR),
    (RDKafkaLogLevel::Warning, Level::WARN),
    (RDKafkaLogLevel::Notice, Level::INFO),
    (RDKafkaLogLevel::Info, Level::INFO),
    (RDKafkaLogLevel::Debug, Level::DEBUG),
];

/// A connection-failure line is never more severe than warn. Every other line
/// keeps rdkafka's default level.
#[test]
fn connection_failure_lines_log_at_most_warn() {
    for (level, default) in DEFAULT_LEVELS {
        assert_eq!(line_level(level, "BROKER"), default, "{level:?}");
        assert_eq!(
            line_level(level, CONNECTION_FAILURE),
            default.max(Level::WARN),
            "{level:?}"
        );
    }
}

/// Connection failures that librdkafka retries log at warn. An error that
/// needs a person, or that carries no code, logs at error.
#[test]
fn only_connection_errors_log_at_warn() {
    let warn = [
        RDKafkaErrorCode::BrokerTransportFailure,
        RDKafkaErrorCode::Resolve,
        RDKafkaErrorCode::OperationTimedOut,
        RDKafkaErrorCode::RequestTimedOut,
        RDKafkaErrorCode::NetworkException,
    ];
    let error = [
        RDKafkaErrorCode::AllBrokersDown,
        RDKafkaErrorCode::Authentication,
        RDKafkaErrorCode::SaslAuthenticationFailed,
        RDKafkaErrorCode::SSL,
        RDKafkaErrorCode::Fatal,
        RDKafkaErrorCode::MessageSizeTooLarge,
    ];

    for code in warn {
        assert_eq!(
            error_level(&KafkaError::Global(code)),
            Level::WARN,
            "{code:?}"
        );
    }
    for code in error {
        assert_eq!(
            error_level(&KafkaError::Global(code)),
            Level::ERROR,
            "{code:?}"
        );
    }
    assert_eq!(error_level(&KafkaError::NoMessageReceived), Level::ERROR);
}

/// Every client enables TCP keep-alive on its broker sockets. It sends an idle
/// limit for broker connections exactly when one is configured, in whole
/// milliseconds.
///
/// Falsify: drop the `socket.keepalive.enable` setting from `base_config`, or
/// set `connections.max.idle.ms` when no limit is configured.
#[quickcheck]
fn prop_base_config_keeps_alive_and_sends_the_idle_limit(idle: Option<Duration>) -> bool {
    let config = base_config("kafka:9092", idle);
    let expected = idle.map(|idle| idle.as_millis().to_string());

    config.get("socket.keepalive.enable") == Some("true")
        && config.get("connections.max.idle.ms") == expected.as_deref()
}

/// Every Kafka client configuration accepts an idle limit exactly when it is
/// at least 62 seconds and at most 2^31 - 1 milliseconds. A shorter limit can
/// close a connection that waits for a reply. librdkafka cannot carry a
/// longer limit.
///
/// Falsify: drop `validate_connections_max_idle` from any configuration, or
/// move `MIN_CONNECTIONS_MAX_IDLE` or `MAX_CONNECTIONS_MAX_IDLE`.
#[quickcheck]
fn prop_idle_limits_accept_only_what_librdkafka_carries(
    anchor: u8,
    below: bool,
    exponent: u8,
) -> Result<bool> {
    let min = Duration::from_secs(62);
    let max = Duration::from_millis(i32::MAX.unsigned_abs().into());
    let idle = near_bound(min, max, anchor, below, exponent);
    let servers = vec!["kafka:9092".to_owned()];
    let carried = (min..=max).contains(&idle);

    let consumer = ConsumerConfiguration::builder()
        .bootstrap_servers(servers.clone())
        .group_id("idle")
        .connections_max_idle(idle)
        .build()?;
    let producer = ProducerConfiguration::builder()
        .bootstrap_servers(servers.clone())
        .source_system("idle")
        .connections_max_idle(idle)
        .build()?;
    let admin = AdminConfiguration::builder()
        .bootstrap_servers(servers)
        .connections_max_idle(idle)
        .build()?;

    Ok([
        consumer.validate().is_ok(),
        producer.validate().is_ok(),
        admin.validate().is_ok(),
    ]
    .iter()
    .all(|&accepted| accepted == carried))
}
