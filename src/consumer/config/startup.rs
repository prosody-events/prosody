//! The rules that a consumer checks before it starts, the lane limit that the
//! check gives, the resolved `max_uncommitted`, and the start log.

use super::{CommonConfiguration, ConsumerConfiguration, MAX_UNCOMMITTED};
use crate::consumer::middleware::scheduler::SchedulerConfiguration;
use crate::timers::store::SegmentVersion;
use humantime::format_duration;
use smallvec::SmallVec;
use std::fmt::{self, Display, Formatter};
use std::time::Duration;
use thiserror::Error;
use tracing::{info, warn};

/// The smallest derived `max_uncommitted`. A consumer without scheduler
/// settings takes it.
const DERIVED_FLOOR: usize = 64;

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
pub(crate) struct LaneLimit(Duration);

impl LaneLimit {
    /// The lane limit of the default configuration: 15 s.
    #[cfg(test)]
    pub(crate) const DEFAULT: Self = Self(Duration::from_secs(15));

    /// The lane limit of `timeout` and `stall`, for a test without a
    /// configuration.
    #[cfg(test)]
    pub(crate) fn of(timeout: Duration, stall: Duration) -> Result<Self, StartupRule> {
        Self::new(timeout, stall)
    }

    /// The lane limit of `timeout` and `stall`, or the rule that a zero limit
    /// breaks.
    fn new(timeout: Duration, stall: Duration) -> Result<Self, StartupRule> {
        let limit = timeout.min(stall.saturating_sub(timeout)) / 4;
        if limit.is_zero() {
            return Err(StartupRule::LaneLimit { timeout, stall });
        }
        Ok(Self(limit))
    }

    /// The limit. It is above zero.
    pub(crate) fn get(self) -> Duration {
        self.0
    }
}

/// Checks each rule that a consumer needs before it starts, and returns the
/// lane limit. Each pipeline, low-latency, and best-effort constructor calls
/// it. A high-level `subscribe` calls it before it reads storage or registers
/// batches.
///
/// A consumer starts only with a lane limit above zero. When runs are on, it
/// also needs a `max_uncommitted` of at least twice the run length.
/// Otherwise one run can hold every message permit. The check refuses a set
/// value below that. A derived value is never below it, because the range
/// rule keeps the run length at most 128.
///
/// # Errors
///
/// [`StartupError`] for a configuration that breaks one or more rules.
pub(crate) fn check(
    consumer: &ConsumerConfiguration,
    common: &CommonConfiguration,
) -> Result<LaneLimit, StartupError> {
    let stall = consumer.stall_threshold;
    let limit = LaneLimit::new(common.timeout.effective(stall), stall);

    let run_length = common.scheduler.max_run_length;
    let runs = consumer
        .max_uncommitted
        .filter(|&set| run_length > 1 && set < run_length.saturating_mul(2))
        .map(|set| StartupRule::MaxUncommitted { set, run_length });

    match (limit, runs) {
        (Ok(limit), None) => Ok(limit),
        (limit, runs) => Err(StartupError(limit.err().into_iter().chain(runs).collect())),
    }
}

/// The `max_uncommitted` of a consumer: the value that the user set, or else
/// a derived value. The derived value is the largest of 64, twice
/// `max_concurrency`, and twice `max_run_length`, at most
/// [`MAX_UNCOMMITTED`]. A run and the backlog behind it share this limit,
/// and each lane member keeps one permit. So twice the run length keeps half
/// of the permits for other keys. A consumer without scheduler settings, as
/// in direct mode, derives 64.
///
/// Every reader of the limit takes this value, never the configuration
/// field.
pub(crate) fn max_uncommitted(
    consumer: &ConsumerConfiguration,
    scheduler: Option<&SchedulerConfiguration>,
) -> usize {
    consumer.max_uncommitted.unwrap_or_else(|| {
        scheduler.map_or(DERIVED_FLOOR, |scheduler| {
            scheduler
                .max_concurrency
                .max(scheduler.max_run_length)
                .saturating_mul(2)
                .clamp(DERIVED_FLOOR, MAX_UNCOMMITTED)
        })
    })
}

/// Logs the start of a consumer: the release, the run length, the
/// `max_uncommitted` and whether it is derived, and the timer segment layout.
/// It also warns when the user set `max_uncommitted` below
/// `max_concurrency`. The consumer start calls it once.
pub(crate) fn log_start(
    consumer: &ConsumerConfiguration,
    scheduler: Option<&SchedulerConfiguration>,
    max_uncommitted: usize,
    layout: SegmentVersion,
) {
    info!(
        release = env!("CARGO_PKG_VERSION"),
        max_run_length = scheduler.map_or(1, |scheduler| scheduler.max_run_length) as i64,
        max_uncommitted = max_uncommitted as i64,
        derived = consumer.max_uncommitted.is_none(),
        ?layout,
        "Prosody starts a consumer"
    );

    if let (Some(set), Some(scheduler)) = (consumer.max_uncommitted, scheduler)
        && set < scheduler.max_concurrency
    {
        warn!(
            max_uncommitted = set as i64,
            max_concurrency = scheduler.max_concurrency as i64,
            "PROSODY_MAX_UNCOMMITTED is below PROSODY_MAX_CONCURRENCY, so some handler places \
             stay empty. Raise PROSODY_MAX_UNCOMMITTED, or unset it."
        );
    }
}

/// A configuration that breaks one or more rules that the consumer checks
/// before it starts. Each broken rule gives one line, which names the
/// environment variables and the fix. Only the startup check makes one, and
/// it holds at least one rule.
#[derive(Clone, Debug, Eq, Error, PartialEq)]
pub struct StartupError(SmallVec<[StartupRule; 2]>);

impl Display for StartupError {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let mut rules = self.0.iter();
        if let Some(first) = rules.next() {
            write!(f, "{first}")?;
        }
        rules.try_for_each(|rule| write!(f, "\n{rule}"))
    }
}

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

    /// Runs are on, and the user set `max_uncommitted` below twice the run
    /// length.
    #[error(
        "the max_uncommitted {set} is below twice the run length {run_length}, so one run can \
         hold every message permit. Set PROSODY_MAX_UNCOMMITTED to at least {}, unset it, or \
         lower PROSODY_MAX_RUN_LENGTH.",
        run_length.saturating_mul(2)
    )]
    MaxUncommitted {
        /// The `max_uncommitted` that the user set.
        set: usize,
        /// The run length.
        run_length: usize,
    },
}
