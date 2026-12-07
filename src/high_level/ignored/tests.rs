//! The warnings name exactly the set settings that a mode does not read.

use super::ignored;
use crate::high_level::config::ConsumerBuilders;
use crate::high_level::mode::Mode;
use crate::producer::{ProducerConfiguration, ProducerConfigurationBuilder};
use color_eyre::Result;
use quickcheck_macros::quickcheck;
use std::collections::BTreeSet;
use std::time::Duration;

/// Sets one setting through its builder.
type Set = fn(&mut ConsumerBuilders, &mut ProducerConfigurationBuilder);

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
    let settings: [(&str, Set); 15] = [
        ("PROSODY_RETRY_BASE", |c, _| {
            c.retry.base(Duration::from_millis(5));
        }),
        ("PROSODY_RETRY_MAX_DELAY", |c, _| {
            c.retry.max_delay(Duration::from_secs(5));
        }),
        ("PROSODY_MAX_RETRIES", |c, _| {
            c.retry.max_retries(5_u32);
        }),
        ("PROSODY_SEND_TIMEOUT", |_, p| {
            p.send_timeout(Duration::from_secs(5));
        }),
        ("PROSODY_DEFER_ENABLED", |c, _| {
            c.defer.enabled(false);
        }),
        ("PROSODY_DEFER_BASE", |c, _| {
            c.defer.base(Duration::from_secs(5));
        }),
        ("PROSODY_DEFER_MAX_DELAY", |c, _| {
            c.defer.max_delay(Duration::from_secs(5));
        }),
        ("PROSODY_DEFER_FAILURE_THRESHOLD", |c, _| {
            c.defer.failure_threshold(0.5_f64);
        }),
        ("PROSODY_DEFER_FAILURE_WINDOW", |c, _| {
            c.defer.failure_window(Duration::from_secs(5));
        }),
        ("PROSODY_DEFER_STORE_CACHE_SIZE", |c, _| {
            c.defer.store_cache_size(5_usize);
        }),
        ("PROSODY_MONOPOLIZATION_ENABLED", |c, _| {
            c.monopolization.enabled(false);
        }),
        ("PROSODY_MONOPOLIZATION_THRESHOLD", |c, _| {
            c.monopolization.monopolization_threshold(0.5);
        }),
        ("PROSODY_MONOPOLIZATION_WINDOW", |c, _| {
            c.monopolization.window_duration(Duration::from_secs(5));
        }),
        ("PROSODY_MONOPOLIZATION_CACHE_SIZE", |c, _| {
            c.monopolization.cache_size(5_usize);
        }),
        ("PROSODY_FAILURE_TOPIC", |c, _| {
            c.failure_topic.failure_topic("failures");
        }),
    ];
    let mode = [Mode::Pipeline, Mode::LowLatency, Mode::BestEffort][usize::from(mode % 3)];
    let mut consumers = ConsumerBuilders::new()?;
    let mut producer = ProducerConfiguration::builder();
    let mut variables_set = BTreeSet::new();
    let mut expected = BTreeSet::new();

    for (bit, (name, set)) in settings.iter().enumerate() {
        let field = fields >> bit & 1 == 1;
        let variable = variables >> bit & 1 == 1;
        if field {
            set(&mut consumers, &mut producer);
        }
        if variable {
            variables_set.insert(*name);
        }
        if (field || variable) && !reads(mode, name) {
            expected.insert(*name);
        }
    }

    let reported: BTreeSet<_> = ignored(mode, &consumers, &producer, |name| {
        variables_set.contains(name)
    })
    .collect();
    Ok(reported == expected)
}
