//! The rules that a consumer checks before it starts, and the lane limit that
//! the check gives.

use super::{CommonConfiguration, ConsumerConfiguration};
use humantime::format_duration;
use std::time::Duration;
use thiserror::Error;

/// The lane limit of a consumer: a quarter of the smaller of two values. The
/// values are the handler timeout, and the stall threshold less the timeout.
/// A flight has this long beyond its linger. A lane close waits this long.
/// The phases of an attempt of a high-level subscription get at least this
/// long after they start.
///
/// The limit is never zero. Outside tests, only [`check`] makes one, and it
/// refuses a timeout and a stall threshold that give zero. So no later code
/// tests the limit for zero. When each batch step obeys its signal, an
/// attempt that uses lanes ends within the timeout plus three lane limits.
/// That bound is below the stall threshold.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct LaneLimit {
    timeout: Duration,
    stall: Duration,
}

impl LaneLimit {
    /// The lane limit of the default configuration: 15 s.
    #[cfg(test)]
    pub(crate) const DEFAULT: Self = Self {
        timeout: Duration::from_mins(4),
        stall: Duration::from_mins(5),
    };

    /// The lane limit of `timeout` and `stall`, for a test without a
    /// configuration.
    #[cfg(test)]
    pub(crate) fn of(timeout: Duration, stall: Duration) -> Result<Self, StartupRule> {
        Self::new(timeout, stall)
    }

    /// The lane limit of `timeout` and `stall`, or the rule that a zero limit
    /// breaks.
    fn new(timeout: Duration, stall: Duration) -> Result<Self, StartupRule> {
        let limit = Self { timeout, stall };
        if limit.get().is_zero() {
            return Err(StartupRule::LaneLimit { timeout, stall });
        }
        Ok(limit)
    }

    /// The limit. It is above zero.
    pub(crate) fn get(self) -> Duration {
        self.timeout.min(self.stall.saturating_sub(self.timeout)) / 4
    }

    /// The handler timeout that gives the limit.
    pub(crate) fn timeout(self) -> Duration {
        self.timeout
    }

    /// The stall threshold that gives the limit.
    pub(crate) fn stall(self) -> Duration {
        self.stall
    }
}

/// Checks each rule that a consumer needs before it starts, and returns the
/// lane limit. Each pipeline, low-latency, and best-effort constructor calls
/// it. A high-level `subscribe` calls it before it reads storage or registers
/// batches.
///
/// # Errors
///
/// [`StartupError`] for a configuration that breaks a rule.
pub(crate) fn check(
    consumer: &ConsumerConfiguration,
    common: &CommonConfiguration,
) -> Result<LaneLimit, StartupError> {
    let stall = consumer.stall_threshold;
    LaneLimit::new(common.timeout.effective(stall), stall).map_err(StartupError)
}

/// A configuration that breaks a rule that the consumer checks before it
/// starts. The message names the rule, its environment variables, and the
/// fix. Only the startup check makes one.
#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
#[error(transparent)]
pub struct StartupError(StartupRule);

/// A startup rule that a configuration breaks.
#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
pub(crate) enum StartupRule {
    /// The timeout and the stall threshold give a lane limit of zero.
    #[error(
        "the handler timeout {} and the stall threshold {} leave no time for the end of an \
         event. Set PROSODY_TIMEOUT above zero and below PROSODY_STALL_THRESHOLD.",
        format_duration(*timeout),
        format_duration(*stall)
    )]
    LaneLimit {
        /// The handler timeout.
        timeout: Duration,
        /// The stall threshold.
        stall: Duration,
    },
}
