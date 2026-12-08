//! The startup check of a consumer, and its call in a mode constructor.

use super::{common_config, consumer_config, pipeline_config};
use crate::JsonCodec;
use crate::consumer::middleware::tests::test_support::ScriptedHandler;
use crate::consumer::startup::StartupRule;
use crate::consumer::{
    ConsumerError, ConsumerSetup, MAX_UNCOMMITTED, ProsodyConsumer, StartupError, startup,
};
use crate::high_level::config::TriggerStoreConfiguration;
use crate::telemetry::Telemetry;
use color_eyre::Result;
use color_eyre::eyre::ensure;
use humantime::format_duration;
use itertools::Itertools;
use quickcheck::{Arbitrary, Gen};
use quickcheck_macros::quickcheck;
use std::time::Duration;

/// A startup configuration near the edges of each startup rule. Durations
/// count whole nanoseconds, so a quarter can truncate to zero.
#[derive(Clone, Copy, Debug)]
struct Startup {
    stall: Duration,
    /// `None` takes the default timeout of the stall threshold.
    timeout: Option<Duration>,
    /// `max_run_length`, also outside its range of 1 to 128.
    run_length: usize,
    concurrency: usize,
    /// `None` derives `max_uncommitted`.
    max_uncommitted: Option<usize>,
}

impl Arbitrary for Startup {
    fn arbitrary(g: &mut Gen) -> Self {
        let near = |g: &mut Gen| Duration::from_nanos(u64::from(u8::arbitrary(g) % 8));
        let any = |g: &mut Gen| Duration::from_nanos(u64::arbitrary(g));
        let step = |g: &mut Gen, value: usize| {
            value.saturating_add_signed(isize::from(i8::arbitrary(g) % 2))
        };
        let stall = match u8::arbitrary(g) % 4 {
            0 => near(g),
            1 => any(g),
            2 => Duration::from_mins(5),
            _ => Duration::MAX,
        };
        let timeout = match u8::arbitrary(g) % 6 {
            0 => None,
            1 => Some(near(g)),
            2 => Some(stall.saturating_sub(near(g))),
            3 => Some(stall.saturating_add(near(g))),
            4 => Some(any(g)),
            _ => Some(Duration::MAX),
        };
        let run_length = match u8::arbitrary(g) % 4 {
            0 => 1,
            1 => usize::from(u8::arbitrary(g) % 128) + 1,
            2 => 128,
            _ => match u8::arbitrary(g) % 3 {
                0 => 0,
                1 => 129,
                _ => usize::MAX,
            },
        };
        let concurrency = match u8::arbitrary(g) % 4 {
            0 => usize::from(u8::arbitrary(g) % 8) + 1,
            1 => 32,
            2 => step(g, 512),
            _ => usize::from(u16::arbitrary(g)).max(1),
        };
        let max_uncommitted = match u8::arbitrary(g) % 5 {
            0 => None,
            1 | 2 => Some(step(g, run_length.saturating_mul(2))),
            3 => Some(step(g, concurrency)),
            _ => Some(usize::from(u16::arbitrary(g))),
        }
        .map(|value| value.clamp(1, MAX_UNCOMMITTED));
        Self {
            stall,
            timeout,
            run_length,
            concurrency,
            max_uncommitted,
        }
    }
}

/// The startup check passes exactly when every startup rule holds. Its error
/// lists each rule that fails, one line each, in rule order. The lane limit
/// must be above zero. A passed limit is the largest duration whose four
/// times fits in the timeout and in the stall threshold less the timeout.
/// When the run length is above 1, a set `max_uncommitted` must be at least
/// twice the run length. Each line names its variables, and each value
/// follows its name. An unset `max_uncommitted` takes the largest of 64,
/// twice the concurrency, and twice the run length, at most
/// [`MAX_UNCOMMITTED`]. Without scheduler settings it takes 64. After a
/// passed check, a valid run length leaves at least two runs of permits.
#[quickcheck]
fn prop_startup_check(input: Startup) -> Result<()> {
    let mut consumer = consumer_config("startup-check")?;
    consumer.stall_threshold = input.stall;
    consumer.max_uncommitted = input.max_uncommitted;
    let mut common = common_config(None)?;
    common.timeout.timeout = input.timeout;
    common.scheduler.max_run_length = input.run_length;
    common.scheduler.max_concurrency = input.concurrency;

    let (stall, run_length) = (input.stall, input.run_length);
    let timeout = common.timeout.effective(stall);
    let quantum = Duration::from_nanos(4);
    let lane = timeout >= quantum && timeout.checked_add(quantum).is_some_and(|end| end <= stall);
    let runs = input
        .max_uncommitted
        .filter(|&set| run_length > 1 && run_length.checked_mul(2).is_none_or(|twice| set < twice));
    let expected: Vec<StartupRule> = [
        (!lane).then_some(StartupRule::LaneLimit { timeout, stall }),
        runs.map(|set| StartupRule::MaxUncommitted { set, run_length }),
    ]
    .into_iter()
    .flatten()
    .collect();

    match startup::check(&consumer, &common) {
        Ok(limit) => {
            ensure!(
                expected.is_empty(),
                "the check passed, but {expected:?} fail"
            );
            let limit = limit.get();
            let fits = |limit: Duration| {
                limit.checked_mul(4).is_some_and(|four| {
                    four <= timeout && timeout.checked_add(four).is_some_and(|end| end <= stall)
                })
            };
            ensure!(
                !limit.is_zero() && fits(limit),
                "the limit {limit:?} does not fit"
            );
            let next = limit + Duration::from_nanos(1);
            ensure!(!fits(next), "the limit {limit:?} is not the largest");
        }
        Err(error) => {
            let text = error.to_string();
            ensure!(
                text == expected.iter().join("\n"),
                "the error {text:?} does not list exactly {expected:?}"
            );
            for part in expected.iter().flat_map(named) {
                ensure!(
                    text.contains(&part),
                    "the error {text:?} does not name {part}"
                );
            }
        }
    }

    let derived = 64_usize
        .max(input.concurrency.saturating_mul(2))
        .max(run_length.saturating_mul(2))
        .min(MAX_UNCOMMITTED);
    let resolved = startup::max_uncommitted(&consumer, Some(&common.scheduler));
    ensure!(
        resolved == input.max_uncommitted.unwrap_or(derived),
        "the consumer resolved {resolved}, not {derived} or the set value"
    );
    let alone = startup::max_uncommitted(&consumer, None);
    ensure!(
        alone == input.max_uncommitted.unwrap_or(64),
        "a consumer without scheduler settings resolved {alone}"
    );
    ensure!(
        !expected.is_empty() || !(2..=128).contains(&run_length) || resolved >= 2 * run_length,
        "a started consumer with run length {run_length} has only {resolved} permits"
    );
    Ok(())
}

/// A pipeline constructor checks the range of the run length before the
/// startup rules, and it returns the error of the startup check. It starts
/// when every rule holds, also at a run length of 128 with monopolization
/// detection on. One mode is enough, because each mode builds its state
/// through the same checks.
#[tokio::test]
async fn pipeline_takes_the_startup_checks() -> Result<()> {
    let (_, built) = pipeline(129, Some(64), None).await?;
    ensure!(
        matches!(built, Err(ConsumerError::Configuration(_))),
        "a run length of 129 gave {built:?}"
    );

    let stall = consumer_config("startup-wiring")?.stall_threshold;
    let (checked, built) = pipeline(2, Some(3), Some(stall)).await?;
    ensure!(
        matches!(
            (&checked, &built),
            (Some(checked), Err(ConsumerError::Startup(error))) if error == checked
        ),
        "the pipeline gave {built:?}, not the error of the check {checked:?}"
    );

    let (_, built) = pipeline(128, None, None).await?;
    ensure!(built.is_ok(), "the pipeline failed with {built:?}");
    Ok(())
}

/// What the error line of `rule` must name: its variables, and each value
/// after its name.
fn named(rule: &StartupRule) -> [String; 3] {
    match *rule {
        StartupRule::LaneLimit { timeout, stall } => {
            let [timeout, stall] = [timeout, stall].map(format_duration);
            [
                "PROSODY_TIMEOUT".to_owned(),
                "PROSODY_STALL_THRESHOLD".to_owned(),
                format!("timeout {timeout} and the stall threshold {stall} "),
            ]
        }
        StartupRule::MaxUncommitted { set, run_length } => [
            "PROSODY_MAX_UNCOMMITTED".to_owned(),
            "PROSODY_MAX_RUN_LENGTH".to_owned(),
            format!("max_uncommitted {set} is below twice the run length {run_length},"),
        ],
    }
}

/// Builds a pipeline consumer with monopolization detection on, and shuts it
/// down if it starts. Returns the error of the startup check beside the
/// result of the constructor.
async fn pipeline(
    run_length: usize,
    max_uncommitted: Option<usize>,
    timeout: Option<Duration>,
) -> Result<(Option<StartupError>, Result<(), ConsumerError>)> {
    let mut consumer = consumer_config("startup-wiring")?;
    consumer.max_uncommitted = max_uncommitted;
    let mut common = common_config(None)?;
    common.scheduler.max_run_length = run_length;
    common.timeout.timeout = timeout;
    let mut config = pipeline_config()?;
    config.monopolization.enabled = true;
    let checked = startup::check(&consumer, &common).err();

    let trigger_store = TriggerStoreConfiguration::InMemory;
    let setup = ConsumerSetup {
        consumer: &consumer,
        trigger_store: &trigger_store,
        common: &common,
    };
    let built = ProsodyConsumer::<JsonCodec>::pipeline_consumer(
        setup,
        config,
        Telemetry::new(),
        ScriptedHandler::success(),
    )
    .await;
    let built = match built {
        Ok(built) => {
            built.shutdown().await;
            Ok(())
        }
        Err(error) => Err(error),
    };
    Ok((checked, built))
}
