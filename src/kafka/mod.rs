//! Shared setup for every librdkafka client: connection settings and log
//! levels.
//!
//! Build each client configuration with [`base_config`]. Create each client
//! with [`LogContext`].
//!
//! librdkafka reconnects to a broker by itself after a connection fails, but
//! the default rdkafka client context logs each failure at error. A failed
//! connection needs action only when it persists, and stall detection reports
//! a client that stops. So Prosody logs connection failures at warn. A `FAIL`
//! log line can also carry an authentication or SSL failure. The error
//! callback reports that failure with its own code, which stays at error with
//! every other librdkafka error.

use rdkafka::ClientContext;
use rdkafka::config::{ClientConfig, RDKafkaLogLevel};
use rdkafka::consumer::ConsumerContext;
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use std::time::Duration;
use tracing::Level;
use validator::ValidationError;

use crate::error::log_at;

mod cluster;
#[cfg(test)]
mod tests;

pub use cluster::{KafkaCluster, KafkaClusterError};

/// librdkafka's socket timeout. Prosody keeps the 60-second default.
const SOCKET_TIMEOUT: Duration = Duration::from_secs(60);

/// The most that librdkafka subtracts from an idle limit. It gives each
/// broker a different limit, so the connections do not all close together.
const IDLE_JITTER: Duration = Duration::from_secs(2);

/// The shortest idle limit for a broker connection.
///
/// The idle limit must not be shorter than the longest wait for a reply on a
/// healthy connection, which the socket timeout bounds. librdkafka measures
/// idle time from the last send or receive, so a shorter limit closes a
/// connection that waits for a reply.
const MIN_CONNECTIONS_MAX_IDLE: Duration = SOCKET_TIMEOUT.saturating_add(IDLE_JITTER);

/// The longest idle limit that librdkafka accepts for a broker connection.
const MAX_CONNECTIONS_MAX_IDLE: Duration = Duration::from_millis(2_147_483_647);

/// The librdkafka log facility for a failed broker connection.
const CONNECTION_FAILURE: &str = "FAIL";

/// A client context that applies Prosody's librdkafka log levels.
#[derive(Clone, Copy, Debug)]
pub(crate) struct LogContext;

impl ClientContext for LogContext {
    fn log(&self, level: RDKafkaLogLevel, fac: &str, log_message: &str) {
        log_line(level, fac, log_message);
    }

    fn error(&self, error: KafkaError, reason: &str) {
        log_error(&error, reason);
    }
}

impl ConsumerContext for LogContext {}

/// The base configuration for a librdkafka client that connects to
/// `bootstrap_servers`. The client forwards log lines at error and above.
///
/// Some networks drop an idle flow without notice. EC2 connection tracking on
/// Nitro v6 instances, NAT gateways, and NLBs drop it after 350 s. Azure drops
/// it after 240 s. A request on a dropped flow stalls until
/// `socket.timeout.ms` ends it. Two settings keep broker connections usable:
///
/// - TCP keep-alive is on for every broker socket. The host kernel sends the
///   probes, at the interval in its `net.ipv4.tcp_keepalive_*` settings.
///   librdkafka cannot set that interval. A host that probes more often than
///   its network drops idle flows keeps each flow open. At the Linux default of
///   2 hours, keep-alive has no effect.
/// - When `connections_max_idle` is set, the client closes a broker connection
///   after that long without traffic. It connects again when it needs that
///   broker. Use it on a host that cannot tune keep-alive. Set it below the
///   time after which the network drops an idle flow. When it is `None`,
///   librdkafka applies its own default, which closes idle connections only to
///   Azure brokers.
pub(crate) fn base_config(
    bootstrap_servers: impl Into<String>,
    connections_max_idle: Option<Duration>,
) -> ClientConfig {
    let mut config = ClientConfig::new();
    config
        .set("bootstrap.servers", bootstrap_servers)
        .set("socket.keepalive.enable", "true")
        .set_log_level(RDKafkaLogLevel::Error);

    if let Some(idle) = connections_max_idle {
        config.set("connections.max.idle.ms", idle.as_millis().to_string());
    }
    config
}

/// Validates an idle limit for broker connections. See
/// [`MIN_CONNECTIONS_MAX_IDLE`] and [`base_config`].
pub(crate) fn validate_connections_max_idle(idle: &Duration) -> Result<(), ValidationError> {
    if *idle < MIN_CONNECTIONS_MAX_IDLE {
        return Err(ValidationError::new("below_the_minimum"));
    }
    validate_millis(*idle, MAX_CONNECTIONS_MAX_IDLE)
}

/// Validates a duration that reaches librdkafka in whole milliseconds. A
/// sub-millisecond duration truncates to zero, which has a special meaning, so
/// the check rejects it. The check also rejects a duration above `max`.
pub(crate) fn validate_millis(duration: Duration, max: Duration) -> Result<(), ValidationError> {
    if duration.as_millis() == 0 {
        return Err(ValidationError::new("below_a_millisecond"));
    }
    if duration > max {
        return Err(ValidationError::new("above_the_maximum"));
    }
    Ok(())
}

/// Logs one librdkafka log line at the level that [`line_level`] selects.
pub(crate) fn log_line(level: RDKafkaLogLevel, fac: &str, message: &str) {
    log_at!(line_level(level, fac), target: "librdkafka", "librdkafka: {fac} {message}");
}

/// Logs one librdkafka error at the level that [`error_level`] selects.
pub(crate) fn log_error(error: &KafkaError, reason: &str) {
    log_at!(error_level(error), target: "rdkafka::client", "librdkafka: {error}: {reason}");
}

/// Maps a librdkafka log line to a tracing level. An error-level line about a
/// failed broker connection logs at warn.
fn line_level(level: RDKafkaLogLevel, fac: &str) -> Level {
    let level = match level {
        RDKafkaLogLevel::Emerg
        | RDKafkaLogLevel::Alert
        | RDKafkaLogLevel::Critical
        | RDKafkaLogLevel::Error => Level::ERROR,
        RDKafkaLogLevel::Warning => Level::WARN,
        RDKafkaLogLevel::Notice | RDKafkaLogLevel::Info => Level::INFO,
        RDKafkaLogLevel::Debug => Level::DEBUG,
    };
    // A more verbose tracing level compares greater.
    if fac == CONNECTION_FAILURE {
        level.max(Level::WARN)
    } else {
        level
    }
}

/// Maps a librdkafka client error to a tracing level. A connection failure
/// that librdkafka retries logs at warn.
fn error_level(error: &KafkaError) -> Level {
    if is_connection_failure(error) {
        Level::WARN
    } else {
        Level::ERROR
    }
}

/// Whether `error` reports a failed broker connection or a timeout. librdkafka
/// retries these by itself.
pub(crate) fn is_connection_failure(error: &KafkaError) -> bool {
    matches!(
        error.rdkafka_error_code(),
        Some(
            RDKafkaErrorCode::BrokerTransportFailure
                | RDKafkaErrorCode::Resolve
                | RDKafkaErrorCode::OperationTimedOut
                | RDKafkaErrorCode::RequestTimedOut
                | RDKafkaErrorCode::NetworkException,
        )
    )
}
