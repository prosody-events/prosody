//! The startup messages name exactly the set settings that a mode does not
//! read.

use super::ignored;
use crate::high_level::config::ConsumerBuilders;
use crate::high_level::mode::Mode;
use crate::producer::{ProducerConfiguration, ProducerConfigurationBuilder};
use color_eyre::Result;
use quickcheck_macros::quickcheck;
use std::collections::BTreeSet;
use std::time::Duration;

/// The settings, in the bit order of [`set_fields`].
const SETTINGS: [&str; 15] = [
    "PROSODY_RETRY_BASE",
    "PROSODY_RETRY_MAX_DELAY",
    "PROSODY_MAX_RETRIES",
    "PROSODY_SEND_TIMEOUT",
    "PROSODY_DEFER_ENABLED",
    "PROSODY_DEFER_BASE",
    "PROSODY_DEFER_MAX_DELAY",
    "PROSODY_DEFER_FAILURE_THRESHOLD",
    "PROSODY_DEFER_FAILURE_WINDOW",
    "PROSODY_DEFER_STORE_CACHE_SIZE",
    "PROSODY_MONOPOLIZATION_ENABLED",
    "PROSODY_MONOPOLIZATION_THRESHOLD",
    "PROSODY_MONOPOLIZATION_WINDOW",
    "PROSODY_MONOPOLIZATION_CACHE_SIZE",
    "PROSODY_FAILURE_TOPIC",
];

/// Whether bit `index` of `bits` is one.
fn bit(bits: u16, index: usize) -> bool {
    bits >> index & 1 == 1
}

/// Sets the builder field of each setting in [`SETTINGS`] whose bit is one.
fn set_fields(bits: u16, c: &mut ConsumerBuilders, p: &mut ProducerConfigurationBuilder) {
    let zero = |index| bit(bits, index).then_some(Duration::ZERO);
    c.retry.base = zero(0);
    c.retry.max_delay = zero(1);
    c.retry.max_retries = bit(bits, 2).then_some(0);
    p.send_timeout = bit(bits, 3).then_some(None);
    c.defer.enabled = bit(bits, 4).then_some(false);
    c.defer.base = zero(5);
    c.defer.max_delay = zero(6);
    c.defer.failure_threshold = bit(bits, 7).then_some(0.0_f64);
    c.defer.failure_window = zero(8);
    c.defer.store_cache_size = bit(bits, 9).then_some(0);
    c.monopolization.enabled = bit(bits, 10).then_some(false);
    c.monopolization.monopolization_threshold = bit(bits, 11).then_some(0.0_f64);
    c.monopolization.window_duration = zero(12);
    c.monopolization.cache_size = bit(bits, 13).then_some(0);
    c.failure_topic.failure_topic = bit(bits, 14).then(String::new);
}

/// Whether `mode` reads the setting of `name`. The model groups the settings
/// by mode, apart from the rows of [`ignored`].
fn reads(mode: Mode, name: &str) -> bool {
    let retry = name.starts_with("PROSODY_RETRY_");
    match mode {
        Mode::Pipeline => {
            retry
                || name.starts_with("PROSODY_DEFER_")
                || name.starts_with("PROSODY_MONOPOLIZATION_")
        }
        Mode::LowLatency => {
            retry
                || matches!(
                    name,
                    "PROSODY_MAX_RETRIES" | "PROSODY_SEND_TIMEOUT" | "PROSODY_FAILURE_TOPIC"
                )
        }
        Mode::BestEffort => name == "PROSODY_SEND_TIMEOUT",
    }
}

/// A setting is reported exactly when its builder field or its variable is
/// set and the mode does not read it.
///
/// Falsify: mark `PROSODY_MAX_RETRIES` as read in pipeline mode, or drop the
/// builder check or the variable check in `ignored`.
#[quickcheck]
fn reports_exactly_the_unread_settings(mode: u8, fields: u16, variables: u16) -> Result<bool> {
    let mode = [Mode::Pipeline, Mode::LowLatency, Mode::BestEffort][usize::from(mode % 3)];
    let mut consumers = ConsumerBuilders::new()?;
    let mut producer = ProducerConfiguration::builder();
    set_fields(fields, &mut consumers, &mut producer);

    let expected: BTreeSet<_> = (0..SETTINGS.len())
        .filter(|&index| bit(fields, index) || bit(variables, index))
        .map(|index| SETTINGS[index])
        .filter(|name| !reads(mode, name))
        .collect();
    let variable =
        |name: &str| (0..SETTINGS.len()).any(|i| bit(variables, i) && SETTINGS[i] == name);
    let reported: BTreeSet<_> = ignored(mode, &consumers, &producer, variable).collect();
    Ok(reported == expected)
}
