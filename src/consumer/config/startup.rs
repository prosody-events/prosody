//! The rules that a consumer checks before it starts, the flush budget that the
//! check returns, the resolved `max_uncommitted`, and the start log.

use super::transactional::check_sends;
use super::{CommonConfiguration, ConsumerConfiguration, MAX_UNCOMMITTED};
use crate::consumer::middleware::scheduler::SchedulerConfiguration;
use crate::high_level::mode::Mode;
use humantime::format_duration;
use std::fmt::{self, Display, Formatter};
use std::time::Duration;
use thiserror::Error;
use tracing::{info, warn};

/// The smallest derived `max_uncommitted`. A consumer without scheduler
/// settings takes it.
const MIN_DERIVED_UNCOMMITTED: usize = 64;

/// The transaction timeout of each transactional producer. A recovery window
/// is at least this long, so a batch never expires while its transaction can
/// still commit.
pub(crate) const TRANSACTION_TIMEOUT: Duration = Duration::from_mins(1);

/// The largest clock error between two hosts that a recovery window allows
/// for. Kafka measures retention from record timestamps, and the stores
/// measure expiry from their write times, but the deadline of a batch comes
/// from the clock of its owner. Each limit that must outlive the deadline is
/// at least this much longer than the window.
pub(crate) const CLOCK_MARGIN: Duration = Duration::from_mins(5);

/// The transactional producer of a consumer. Each caller of [`check`] names
/// one of the two cases, which `Option<Mode>` would hide behind `None`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Producer {
    /// A low-level consumer has no transactional producer.
    Missing,
    /// A consumer with a transactional producer, in its processing mode.
    Present(Mode),
}

/// The flush budget of a consumer: a quarter of the smaller of two values. The
/// values are the handler timeout, and the stall threshold less the timeout.
/// A group has this long beyond its `max_wait`. A close of the groups waits
/// this long.
/// The phases of an attempt of a high-level subscription get at least this
/// long after they start.
///
/// The budget is never zero. Outside tests, only [`check`] makes one, and it
/// refuses a timeout and a stall threshold that give zero. So no later code
/// tests the budget for zero. When each batch step obeys its signal, an
/// attempt that uses groups ends within the timeout plus three flush budgets.
/// That bound is below the stall threshold.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct FlushBudget(Duration);

impl FlushBudget {
    /// The flush budget of the default configuration: 15 s.
    #[cfg(test)]
    pub(crate) const DEFAULT: Self = Self(Duration::from_secs(15));

    /// The flush budget of `timeout` and `stall`, for a test without a
    /// configuration.
    #[cfg(test)]
    pub(crate) fn of(timeout: Duration, stall: Duration) -> Result<Self, StartupRule> {
        Self::new(timeout, stall)
    }

    /// The flush budget of `timeout` and `stall`, or the rule that a zero
    /// budget breaks.
    fn new(timeout: Duration, stall: Duration) -> Result<Self, StartupRule> {
        let budget = timeout.min(stall.saturating_sub(timeout)) / 4;
        if budget.is_zero() {
            return Err(StartupRule::FlushBudget { timeout, stall });
        }
        Ok(Self(budget))
    }

    /// The budget. It is above zero.
    pub(crate) fn get(self) -> Duration {
        self.0
    }
}

/// The `max_uncommitted` of a consumer: the value that the user set, or else
/// a derived value. The derived value is the largest of 64, twice
/// `max_concurrency`, and twice a `max_run_length` that the user set, at most
/// [`MAX_UNCOMMITTED`]. A run and the backlog behind it share this value,
/// and each merger member keeps one permit. So twice the run length keeps half
/// of the permits for other keys.
///
/// Every reader of the value takes this type, never the configuration
/// field. [`check`] returns it to the consumer that it starts.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct MaxUncommitted(usize);

impl MaxUncommitted {
    /// The value of a consumer with `scheduler` settings.
    pub(crate) fn new(
        consumer: &ConsumerConfiguration,
        scheduler: &SchedulerConfiguration,
    ) -> Self {
        Self(consumer.max_uncommitted.unwrap_or_else(|| {
            scheduler
                .max_concurrency
                .max(scheduler.max_run_length.unwrap_or(0))
                .saturating_mul(2)
                .clamp(MIN_DERIVED_UNCOMMITTED, MAX_UNCOMMITTED)
        }))
    }

    /// The value of a consumer without scheduler settings.
    pub(crate) fn without_scheduler(consumer: &ConsumerConfiguration) -> Self {
        Self(consumer.max_uncommitted.unwrap_or(MIN_DERIVED_UNCOMMITTED))
    }

    /// The value.
    pub(crate) fn get(self) -> usize {
        self.0
    }

    /// The run length: the value that the user set, or else half of this
    /// value, at least 1. An unset run length therefore always passes
    /// [`check`].
    pub(crate) fn run_length(self, scheduler: &SchedulerConfiguration) -> usize {
        scheduler.max_run_length.unwrap_or(self.0 / 2).max(1)
    }
}

/// Checks each rule that a consumer needs before it starts, and returns the
/// flush budget and the resolved `max_uncommitted`. Each pipeline,
/// low-latency, and best-effort constructor calls it with its `producer`. A
/// high-level `subscribe` calls it before it reads storage or registers
/// batches. Each caller checks the range of the scheduler settings first.
///
/// A consumer starts only with a flush budget above zero. When runs are on, it
/// also needs a `max_uncommitted` of at least twice the run length.
/// Otherwise one run can hold every message permit. Only a run length that
/// the user set can break this rule. The transactional recovery window must
/// be at least [`TRANSACTION_TIMEOUT`], and the window plus [`CLOCK_MARGIN`]
/// must be below the dedup TTL. So the dedup ids and the commit evidence of a
/// batch outlive its deadline. A transactional selection also needs the rules
/// of [`check_sends`].
///
/// # Errors
///
/// [`StartupError`] for a configuration that breaks one or more rules.
pub(crate) fn check(
    consumer: &ConsumerConfiguration,
    common: &CommonConfiguration,
    producer: Producer,
) -> Result<(FlushBudget, MaxUncommitted), StartupError> {
    let stall = consumer.stall_threshold;
    let budget = FlushBudget::new(common.timeout.effective(stall), stall);

    let max_uncommitted = MaxUncommitted::new(consumer, &common.scheduler);
    let run_length = max_uncommitted.run_length(&common.scheduler);
    let runs = (run_length > 1 && max_uncommitted.0 < run_length.saturating_mul(2)).then_some(
        StartupRule::MaxUncommitted {
            value: max_uncommitted.0,
            run_length,
        },
    );

    let window = consumer.transactional_recovery_window;
    let ttl = common.dedup.ttl;
    let short = window < TRANSACTION_TIMEOUT;
    let window = (short || window.saturating_add(CLOCK_MARGIN) >= ttl)
        .then_some(StartupRule::RecoveryWindow { window, ttl });
    let [sends, collection] = check_sends(consumer, &common.keyed_state, producer);

    let mut broken = [budget.err(), runs, window, sends, collection]
        .into_iter()
        .flatten();
    match broken.next() {
        Some(first) => Err(StartupError(first, broken.collect())),
        None => Ok((budget?, max_uncommitted)),
    }
}

/// Logs the start of a consumer, once, with its resolved settings. Warns when
/// the user set `max_uncommitted` below `max_concurrency`.
pub(crate) fn log_start(
    consumer: &ConsumerConfiguration,
    scheduler: Option<&SchedulerConfiguration>,
    max_uncommitted: MaxUncommitted,
) {
    info!(
        release = env!("CARGO_PKG_VERSION"),
        max_run_length =
            scheduler.map_or(1, |scheduler| max_uncommitted.run_length(scheduler)) as i64,
        max_uncommitted = max_uncommitted.0 as i64,
        max_uncommitted_derived = consumer.max_uncommitted.is_none(),
        assignor = %consumer.assignor(),
        assignor_derived = consumer.assignor.is_none(),
        "Prosody starts a consumer"
    );

    if let (Some(set), Some(scheduler)) = (consumer.max_uncommitted, scheduler)
        && set < scheduler.max_concurrency
    {
        warn!(
            max_uncommitted = set as i64,
            max_concurrency = scheduler.max_concurrency as i64,
            "PROSODY_MAX_UNCOMMITTED is below PROSODY_MAX_CONCURRENCY, so Prosody cannot run that \
             many handlers at once. Raise PROSODY_MAX_UNCOMMITTED, or unset it."
        );
    }
}

/// A configuration that breaks one or more rules that the consumer checks
/// before it starts. Each broken rule gives one line, which names the
/// environment variables and the fix. Only the startup checks make one. It
/// holds the first broken rule, so it is never empty, and a boxed list of the
/// later rules. The box keeps [`ConsumerError`](crate::consumer::ConsumerError)
/// small, and it allocates only when two or more rules break.
#[derive(Clone, Debug, Eq, Error, PartialEq)]
pub struct StartupError(StartupRule, Box<[StartupRule]>);

impl From<StartupRule> for StartupError {
    fn from(rule: StartupRule) -> Self {
        Self(rule, Box::default())
    }
}

impl Display for StartupError {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)?;
        (self.1.iter()).try_for_each(|rule| write!(f, "\n{rule}"))
    }
}

/// A startup rule that a configuration breaks.
#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
pub(crate) enum StartupRule {
    /// The timeout and the stall threshold give a flush budget of zero.
    #[error(
        "the handler timeout {} and the stall threshold {} leave no time to finish the \
         batch work of an event. Set PROSODY_TIMEOUT above zero and below PROSODY_STALL_THRESHOLD.",
        format_duration(*timeout),
        format_duration(*stall)
    )]
    FlushBudget {
        /// The handler timeout.
        timeout: Duration,
        /// The stall threshold.
        stall: Duration,
    },

    /// Runs are on, and `max_uncommitted` is below twice the run length.
    #[error(
        "PROSODY_MAX_UNCOMMITTED {value} is below twice PROSODY_MAX_RUN_LENGTH {run_length}, so \
         one run can use every uncommitted message slot, and no other key can start. Set \
         PROSODY_MAX_UNCOMMITTED to at least {}, unset it, or lower PROSODY_MAX_RUN_LENGTH.",
        run_length.saturating_mul(2)
    )]
    MaxUncommitted {
        /// The resolved `max_uncommitted`.
        value: usize,
        /// The run length.
        run_length: usize,
    },

    /// The recovery window is shorter than a transaction, or the dedup ids
    /// can expire before its deadline plus [`CLOCK_MARGIN`].
    #[error(
        "PROSODY_TRANSACTIONAL_RECOVERY_WINDOW {} must be at least {} and at least {} below \
         PROSODY_IDEMPOTENCE_TTL {}, so a decided batch keeps its dedup ids until its \
         deadline. Change one of the two settings.",
        format_duration(*window),
        format_duration(TRANSACTION_TIMEOUT),
        format_duration(CLOCK_MARGIN),
        format_duration(*ttl)
    )]
    RecoveryWindow {
        /// The recovery window.
        window: Duration,
        /// The dedup TTL.
        ttl: Duration,
    },

    /// Transactional sends are selected, but the consumer has no
    /// transactional producer.
    #[error(
        "PROSODY_TRANSACTIONAL_SENDS_FROM_TOPICS names topics, but this consumer has no \
         transactional producer, so Prosody cannot start. Use the high-level client, or remove \
         the topics."
    )]
    NoProducer,

    /// Transactional sends are selected outside the pipeline mode.
    #[error(
        "PROSODY_TRANSACTIONAL_SENDS_FROM_TOPICS names topics, but the mode is {0}, so Prosody \
         cannot start. Transactional sends need the pipeline mode. Use the pipeline mode, or \
         remove the topics."
    )]
    Mode(Mode),

    /// Transactional sends are selected, and a collection is read-uncommitted.
    #[error(
        "PROSODY_TRANSACTIONAL_SENDS_FROM_TOPICS names topics, but the state collection {0} is \
         read-uncommitted, so Prosody cannot start. Register it read-committed, or remove the \
         topics."
    )]
    Uncommitted(&'static str),

    /// Transactional sends are selected, and a collection has a data TTL.
    #[error(
        "PROSODY_TRANSACTIONAL_SENDS_FROM_TOPICS names topics, but the state collection {0} has a \
         TTL, so Prosody cannot start. Register it without a TTL, or remove the topics."
    )]
    Ttl(&'static str),
}
