use super::{CONNECTION_FAILURE, base_config, error_level, line_level};
use crate::admin::AdminConfiguration;
use crate::consumer::ConsumerConfiguration;
use crate::consumer::startup::MaxUncommitted;
use crate::loader::LoaderConfiguration;
use crate::producer::ProducerConfiguration;
use crate::test_util::kafka::near_bound;
use crate::{KafkaCluster, KafkaClusterError};
use color_eyre::Result;
use quickcheck_macros::quickcheck;
use rdkafka::config::RDKafkaLogLevel;
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use std::ptr;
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
    let kafka = KafkaCluster::new(servers.clone())?;

    let consumer = ConsumerConfiguration::builder()
        .group_id("idle")
        .connections_max_idle(idle)
        .build(&kafka)?;
    let producer = ProducerConfiguration::builder()
        .source_system("idle")
        .connections_max_idle(idle)
        .build(&kafka)?;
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

/// A client selects one cluster. Each role keeps its own connection limit.
#[quickcheck]
fn prop_roles_share_one_cluster(
    ports: Vec<u16>,
    producer_idle: u16,
    consumer_idle: u16,
    mock: bool,
) -> Result<()> {
    let mut servers = vec!["bootstrap:9092".to_owned()];
    servers.extend(ports.into_iter().map(|port| format!("broker:{port}")));
    assert!(matches!(
        KafkaCluster::resolve(true, Some(servers.clone())),
        Err(KafkaClusterError::ConflictingServers)
    ));
    assert!(matches!(
        KafkaCluster::resolve(false, None),
        Err(KafkaClusterError::MissingServer)
    ));
    for invalid in [vec![], vec!["broker:9092, ".to_owned()]] {
        assert!(matches!(
            KafkaCluster::new(invalid),
            Err(KafkaClusterError::MissingServer)
        ));
    }
    let kafka = KafkaCluster::resolve(mock, (!mock).then_some(servers.clone()))?;
    assert_eq!(kafka.is_mock(), mock);
    if !mock {
        assert_eq!(kafka.bootstrap_servers(), servers);
    }

    let producer_idle = Duration::from_secs(62 + u64::from(producer_idle));
    let consumer_idle = Duration::from_secs(62 + u64::from(consumer_idle));
    let producer = ProducerConfiguration::builder()
        .source_system("sender")
        .connections_max_idle(producer_idle)
        .build(&kafka)?;
    let consumer = ConsumerConfiguration::builder()
        .group_id("reader")
        .connections_max_idle(consumer_idle)
        .build(&kafka)?;
    let loader = LoaderConfiguration::for_consumer(
        &consumer,
        MaxUncommitted::without_scheduler(&consumer),
        None,
    );

    for role in [&consumer.kafka, &producer.kafka, &loader.kafka] {
        assert!(ptr::eq(role.bootstrap_servers(), kafka.bootstrap_servers()));
    }
    assert_eq!(producer.connections_max_idle, Some(producer_idle));
    assert_eq!(consumer.connections_max_idle, Some(consumer_idle));
    assert_eq!(loader.connections_max_idle, Some(consumer_idle));
    Ok(())
}
