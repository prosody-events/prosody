//! The admin client's librdkafka configuration keeps the base settings, with
//! its idle limit.

use super::{AdminConfiguration, client_config};
use crate::test_util::kafka::extends_base;
use color_eyre::Result;
use quickcheck_macros::quickcheck;
use std::time::Duration;

/// The admin client keeps every base setting, with the configured idle limit.
///
/// Falsify: pass no idle limit to `base_config` in `client_config`.
#[quickcheck]
fn admin_keeps_the_base(idle: Option<Duration>) -> Result<()> {
    let config = AdminConfiguration::builder()
        .bootstrap_servers(vec!["kafka:9092".to_owned()])
        .connections_max_idle(idle)
        .build()?;

    assert!(extends_base(&client_config(&config), idle));
    Ok(())
}
