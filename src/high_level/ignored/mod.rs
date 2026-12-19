//! Startup messages for settings that the chosen mode does not read.

use super::config::ConsumerBuilders;
use super::mode::Mode;
use crate::producer::ProducerConfigurationBuilder;
use crate::util::env_value;
use tracing::info;

/// Logs one message for each set setting that `mode` does not read.
///
/// A setting is set when the caller sets its builder field or its
/// environment variable. Shared deploy manifests often set every variable,
/// so an unread setting is not an error, and the message changes nothing.
pub(crate) fn log_ignored(
    mode: Mode,
    consumers: &ConsumerBuilders,
    producer: &ProducerConfigurationBuilder,
) {
    for setting in ignored(mode, consumers, producer, |name| env_value(name).is_some()) {
        info!(
            setting,
            %mode,
            "{setting} has no effect in {mode} mode. Prosody ignores the value and runs \
             correctly. To stop this message, do not set {setting} for services in {mode} mode."
        );
    }
}

/// The environment variables of the settings that are set but that `mode`
/// does not read. `env` tells whether a variable is set.
///
/// No other data lists the settings that each mode reads. A mode reads whole
/// configurations, but pipeline mode skips the retry limit and the send
/// timeout.
fn ignored(
    mode: Mode,
    consumers: &ConsumerBuilders,
    producer: &ProducerConfigurationBuilder,
    env: impl Fn(&str) -> bool,
) -> impl Iterator<Item = &'static str> {
    let pipeline = matches!(mode, Mode::Pipeline);
    let low_latency = matches!(mode, Mode::LowLatency);
    let retries = pipeline || low_latency;
    let retry = &consumers.retry;
    let defer = &consumers.defer;
    let watch = &consumers.monopolization;

    // Each row: the variable, whether its builder field is set, and whether
    // the mode reads it.
    #[rustfmt::skip]
    let rows = [
        ("PROSODY_RETRY_BASE", retry.base.is_some(), retries),
        ("PROSODY_RETRY_MAX_DELAY", retry.max_delay.is_some(), retries),
        ("PROSODY_MAX_RETRIES", retry.max_retries.is_some(), low_latency),
        ("PROSODY_FAILURE_TOPIC", consumers.failure_topic.failure_topic.is_some(), low_latency),
        ("PROSODY_SEND_TIMEOUT", producer.send_timeout.is_some(), !pipeline),
        ("PROSODY_DEFER_ENABLED", defer.enabled.is_some(), pipeline),
        ("PROSODY_DEFER_BASE", defer.base.is_some(), pipeline),
        ("PROSODY_DEFER_MAX_DELAY", defer.max_delay.is_some(), pipeline),
        ("PROSODY_DEFER_FAILURE_THRESHOLD", defer.failure_threshold.is_some(), pipeline),
        ("PROSODY_DEFER_FAILURE_WINDOW", defer.failure_window.is_some(), pipeline),
        ("PROSODY_DEFER_STORE_CACHE_SIZE", defer.store_cache_size.is_some(), pipeline),
        ("PROSODY_MONOPOLIZATION_ENABLED", watch.enabled.is_some(), pipeline),
        ("PROSODY_MONOPOLIZATION_THRESHOLD", watch.monopolization_threshold.is_some(), pipeline),
        ("PROSODY_MONOPOLIZATION_WINDOW", watch.window_duration.is_some(), pipeline),
        ("PROSODY_MONOPOLIZATION_CACHE_SIZE", watch.cache_size.is_some(), pipeline),
    ];
    rows.into_iter()
        .filter(move |&(name, field, read)| !read && (field || env(name)))
        .map(|(name, ..)| name)
}

#[cfg(test)]
mod tests;
