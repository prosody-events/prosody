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

/// Sets the builder field of one setting.
type Set = fn(&mut ConsumerBuilders, &mut ProducerConfigurationBuilder);

/// Each setting and a setter of its builder field.
#[rustfmt::skip]
const SETTINGS: [(&str, Set); 15] = [
    ("PROSODY_RETRY_BASE", |c, _| c.retry.base = Some(Duration::ZERO)),
    ("PROSODY_RETRY_MAX_DELAY", |c, _| c.retry.max_delay = Some(Duration::ZERO)),
    ("PROSODY_MAX_RETRIES", |c, _| c.retry.max_retries = Some(0)),
    ("PROSODY_SEND_TIMEOUT", |_, p| p.send_timeout = Some(None)),
    ("PROSODY_DEFER_ENABLED", |c, _| c.defer.enabled = Some(false)),
    ("PROSODY_DEFER_BASE", |c, _| c.defer.base = Some(Duration::ZERO)),
    ("PROSODY_DEFER_MAX_DELAY", |c, _| c.defer.max_delay = Some(Duration::ZERO)),
    ("PROSODY_DEFER_FAILURE_THRESHOLD", |c, _| c.defer.failure_threshold = Some(0.0_f64)),
    ("PROSODY_DEFER_FAILURE_WINDOW", |c, _| c.defer.failure_window = Some(Duration::ZERO)),
    ("PROSODY_DEFER_STORE_CACHE_SIZE", |c, _| c.defer.store_cache_size = Some(0)),
    ("PROSODY_MONOPOLIZATION_ENABLED", |c, _| c.monopolization.enabled = Some(false)),
    ("PROSODY_MONOPOLIZATION_THRESHOLD", |c, _| c.monopolization.monopolization_threshold = Some(0.0_f64)),
    ("PROSODY_MONOPOLIZATION_WINDOW", |c, _| c.monopolization.window_duration = Some(Duration::ZERO)),
    ("PROSODY_MONOPOLIZATION_CACHE_SIZE", |c, _| c.monopolization.cache_size = Some(0)),
    ("PROSODY_FAILURE_TOPIC", |c, _| c.failure_topic.failure_topic = Some(String::new())),
];

/// The settings whose bit in `bits` is one.
fn chosen(bits: u16) -> impl Iterator<Item = (&'static str, Set)> {
    let indexed = SETTINGS.into_iter().enumerate();
    indexed
        .filter(move |&(index, _)| bits >> index & 1 == 1)
        .map(|(_, setting)| setting)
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
    for (_, set) in chosen(fields) {
        set(&mut consumers, &mut producer);
    }

    let set_variables: BTreeSet<_> = chosen(variables).map(|(name, _)| name).collect();
    let expected: BTreeSet<_> = chosen(fields | variables)
        .map(|(name, _)| name)
        .filter(|name| !reads(mode, name))
        .collect();
    let variable = |name: &str| set_variables.contains(name);
    let reported: BTreeSet<_> = ignored(mode, &consumers, &producer, variable).collect();
    Ok(reported == expected)
}
