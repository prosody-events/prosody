//! The startup check of a consumer, and its call in a mode constructor.

use super::{common_config, consumer_config, pipeline_config};
use crate::JsonCodec;
use crate::consumer::middleware::CloneProvider;
use crate::consumer::middleware::tests::test_support::{ScriptedHandler, SilentHandler};
use crate::consumer::startup::{MaxUncommitted, Producer, StartupRule, TRANSACTION_TIMEOUT};
use crate::consumer::{
    CommonConfiguration, ConsumerConfiguration, ConsumerError, ConsumerSetup,
    KeyedStateConfiguration, MAX_UNCOMMITTED, ProsodyConsumer, StartupError, startup,
};
use crate::high_level::config::TriggerStoreConfiguration;
use crate::high_level::mode::Mode;
use crate::state::descriptor::{StateDescriptor, value_state};
use crate::state::registry::{CollectionDef, CommitMode};
use crate::telemetry::Telemetry;
use crate::timers::duration::CompactDuration;
use color_eyre::Result;
use color_eyre::eyre::{bail, ensure};
use humantime::format_duration;
use itertools::Itertools;
use quickcheck::{Arbitrary, Gen};
use quickcheck_macros::quickcheck;
use std::array;
use std::time::Duration;

/// The clock margin of the model: five minutes.
const MARGIN: Duration = Duration::from_mins(5);

/// The names of the collections that a configuration registers.
const COLLECTIONS: [&str; 3] = ["c0", "c1", "c2"];

/// A startup configuration near the edges of each startup rule. Durations
/// count whole nanoseconds, so a quarter can truncate to zero.
#[derive(Clone, Copy, Debug)]
struct Startup {
    stall: Duration,
    /// `None` takes the default timeout of the stall threshold.
    timeout: Option<Duration>,
    /// `max_run_length`. `None` derives it from `max_uncommitted`.
    run_length: Option<usize>,
    concurrency: usize,
    /// `None` derives `max_uncommitted`.
    max_uncommitted: Option<usize>,
    /// The transactional recovery window.
    window: Duration,
    /// The dedup TTL.
    ttl: Duration,
    /// Whether the subscribed topic sends transactionally.
    selected: bool,
    /// The transactional producer of the consumer.
    producer: Producer,
    /// For each name of [`COLLECTIONS`], `None` registers no collection.
    /// Otherwise: whether it is read-uncommitted, and whether it has a TTL.
    collections: [Option<(bool, bool)>; 3],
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
        let run_length = match u8::arbitrary(g) % 5 {
            0 => None,
            1 => Some(1),
            2 => Some(usize::from(u8::arbitrary(g)) + 1),
            3 => Some(step(g, 512)),
            _ => Some(usize::from(u16::arbitrary(g))),
        };
        let concurrency = match u8::arbitrary(g) % 4 {
            0 => usize::from(u8::arbitrary(g) % 8) + 1,
            1 => 32,
            2 => step(g, 512),
            _ => usize::from(u16::arbitrary(g)).max(1),
        };
        let max_uncommitted = match u8::arbitrary(g) % 5 {
            0 => None,
            1 | 2 => Some(step(g, run_length.unwrap_or(32).saturating_mul(2))),
            3 => Some(step(g, concurrency)),
            _ => Some(usize::from(u16::arbitrary(g))),
        }
        .map(|value| value.clamp(1, MAX_UNCOMMITTED));
        let ttl = match u8::arbitrary(g) % 3 {
            0 => Duration::from_hours(7 * 24),
            1 => TRANSACTION_TIMEOUT,
            _ => Duration::from_secs(u64::from(u32::arbitrary(g))),
        };
        let edge = ttl.saturating_sub(MARGIN);
        let window = match u8::arbitrary(g) % 6 {
            0 => Duration::from_hours(24),
            1 => TRANSACTION_TIMEOUT.saturating_sub(near(g)),
            2 => edge.saturating_sub(near(g)),
            3 => edge.saturating_add(near(g)),
            4 => ttl.saturating_sub(near(g)),
            _ => any(g),
        };
        let producer = match u8::arbitrary(g) % 4 {
            0 => Producer::Missing,
            1 => Producer::Present(Mode::LowLatency),
            2 => Producer::Present(Mode::BestEffort),
            _ => Producer::Present(Mode::Pipeline),
        };
        let collections = array::from_fn(|_| {
            let rare = |g: &mut Gen| u8::arbitrary(g) % 4 == 0;
            bool::arbitrary(g).then(|| (rare(g), rare(g)))
        });
        Self {
            stall,
            timeout,
            run_length,
            concurrency,
            max_uncommitted,
            window,
            ttl,
            selected: bool::arbitrary(g),
            producer,
            collections,
        }
    }
}

/// The startup check passes exactly when every startup rule holds. The flush
/// budget must be above zero. A passed limit is the largest duration whose
/// four times fits in the timeout and in the stall threshold less the
/// timeout. When the run length is above 1, the resolved `max_uncommitted`
/// must be at least twice the run length. The recovery window must be at
/// least the transaction timeout, and at least five minutes below the dedup
/// TTL. A transactional selection needs a producer in the pipeline mode, and
/// collections that are read-committed without a TTL.
///
/// The error lists each rule that fails, one line each, in rule order. Each
/// line names its variables, and each value follows its name. An unset
/// `max_uncommitted` takes the derived value, which a passed check returns.
/// Without scheduler settings it takes 64.
#[quickcheck]
fn prop_startup_check(input: Startup) -> Result<()> {
    let (consumer, common) = configure(input)?;

    let stall = input.stall;
    let timeout = common.timeout.effective(stall);
    let quantum = Duration::from_nanos(4);
    let merger = timeout >= quantum && timeout.checked_add(quantum).is_some_and(|end| end <= stall);
    let derived = 64_usize
        .max(input.concurrency.saturating_mul(2))
        .max(input.run_length.unwrap_or(0).saturating_mul(2))
        .min(MAX_UNCOMMITTED);
    let resolved = input.max_uncommitted.unwrap_or(derived);
    let run_length = input.run_length.unwrap_or(resolved / 2).max(1);
    let runs = run_length > 1
        && run_length
            .checked_mul(2)
            .is_none_or(|twice| resolved < twice);
    let [sends, collection] = selection_rules(input);
    let expected: Vec<StartupRule> = [
        (!merger).then_some(StartupRule::FlushBudget { timeout, stall }),
        runs.then_some(StartupRule::MaxUncommitted {
            value: resolved,
            run_length,
        }),
        (input.window < TRANSACTION_TIMEOUT || input.window.saturating_add(MARGIN) >= input.ttl)
            .then_some(StartupRule::RecoveryWindow {
                window: input.window,
                ttl: input.ttl,
            }),
        sends,
        collection,
    ]
    .into_iter()
    .flatten()
    .collect();

    match startup::check(&consumer, &common, input.producer) {
        Ok((limit, max_uncommitted)) => {
            ensure!(
                expected.is_empty(),
                "the check passed, but {expected:?} fail"
            );
            ensure!(
                max_uncommitted.get() == resolved,
                "the check resolved {max_uncommitted:?}, not {resolved}"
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

    let full = MaxUncommitted::new(&consumer, &common.scheduler).get();
    ensure!(
        full == resolved,
        "the consumer resolved {full}, not {resolved}"
    );
    let alone = MaxUncommitted::without_scheduler(&consumer).get();
    ensure!(
        alone == input.max_uncommitted.unwrap_or(64),
        "a consumer without scheduler settings resolved {alone}"
    );
    Ok(())
}

/// The consumer and common configurations of `input`.
fn configure(input: Startup) -> Result<(ConsumerConfiguration, CommonConfiguration)> {
    let mut consumer = consumer_config("startup-check")?;
    consumer.stall_threshold = input.stall;
    consumer.max_uncommitted = input.max_uncommitted;
    consumer.transactional_recovery_window = input.window;
    if input.selected {
        consumer.transactional_sends_from_topics = consumer.subscribed_topics.clone();
    }
    let mut common = common_config(None)?;
    common.dedup.ttl = input.ttl;
    common.timeout.timeout = input.timeout;
    common.scheduler.max_run_length = input.run_length;
    common.scheduler.max_concurrency = input.concurrency;
    for (name, (uncommitted, ttl)) in registered(input) {
        let mut definition = CollectionDef::new(ttl.then_some(CompactDuration::new(3_600)));
        if uncommitted {
            definition.commit_mode = CommitMode::ReadUncommitted;
        }
        let descriptor = value_state::<JsonCodec>(name).with_collection_def(definition);
        let _ = common.keyed_state.register(descriptor);
    }
    Ok((consumer, common))
}

/// The registered collections of `input`, in registration order.
fn registered(input: Startup) -> impl Iterator<Item = (&'static str, (bool, bool))> {
    (COLLECTIONS.into_iter().zip(input.collections))
        .filter_map(|(name, collection)| Some((name, collection?)))
}

/// The producer rule and the first collection rule that `input` breaks. A
/// consumer without a selection breaks neither.
fn selection_rules(input: Startup) -> [Option<StartupRule>; 2] {
    if !input.selected {
        return [None, None];
    }
    let producer = match input.producer {
        Producer::Present(Mode::Pipeline) => None,
        Producer::Missing => Some(StartupRule::NoProducer),
        Producer::Present(mode) => Some(StartupRule::Mode(mode)),
    };
    let collection = registered(input).find_map(|(name, collection)| match collection {
        (true, _) => Some(StartupRule::Uncommitted(name)),
        (false, true) => Some(StartupRule::Ttl(name)),
        (false, false) => None,
    });
    [producer, collection]
}

/// A pipeline constructor checks the range of the run length before the
/// startup rules, and it returns the error of the startup check. A low-level
/// pipeline has no transactional producer, so it rejects a selection. It starts
/// when every rule holds, also at the largest run length, 512, with
/// monopolization detection on. One mode is enough, because each mode builds
/// its state through the same checks.
#[tokio::test]
async fn pipeline_takes_the_startup_checks() -> Result<()> {
    let (_, built) = pipeline(513, Some(64), None, false).await?;
    ensure!(
        matches!(built, Err(ConsumerError::Configuration(_))),
        "a run length of 513 gave {built:?}"
    );

    let stall = consumer_config("startup-wiring")?.stall_threshold;
    let (checked, built) = pipeline(2, Some(3), Some(stall), false).await?;
    ensure!(
        matches!(
            (&checked, &built),
            (Some(checked), Err(ConsumerError::Startup(error))) if error == checked
        ),
        "the pipeline gave {built:?}, not the error of the check {checked:?}"
    );

    let (checked, built) = pipeline(512, None, None, true).await?;
    let missing = StartupError::from(StartupRule::NoProducer);
    ensure!(
        checked.as_ref() == Some(&missing)
            && matches!(&built, Err(ConsumerError::Startup(error)) if *error == missing),
        "a selection without a producer gave {built:?}"
    );

    let (_, built) = pipeline(512, None, None, false).await?;
    ensure!(built.is_ok(), "the pipeline failed with {built:?}");
    Ok(())
}

/// The direct constructor has no transactional producer, so it rejects a
/// transactional selection before it connects.
///
/// Falsify: skip `check_sends` in the direct constructor.
#[tokio::test]
async fn direct_rejects_a_selection() -> Result<()> {
    let mut consumer = consumer_config("startup-direct")?;
    consumer.transactional_sends_from_topics = consumer.subscribed_topics.clone();
    let built = ProsodyConsumer::<JsonCodec>::new(
        &consumer,
        &TriggerStoreConfiguration::InMemory,
        KeyedStateConfiguration::builder().build()?,
        CloneProvider::new(SilentHandler),
        Telemetry::new(),
    )
    .await;
    let missing = StartupError::from(StartupRule::NoProducer);
    match built {
        Err(ConsumerError::Startup(error)) if error == missing => Ok(()),
        Err(error) => bail!("the direct constructor failed with {error:?}"),
        Ok(built) => {
            built.shutdown().await;
            bail!("the direct constructor accepted a selection")
        }
    }
}

/// What the error line of `rule` must name: its variables, and each value
/// after its name.
fn named(rule: &StartupRule) -> [String; 3] {
    match *rule {
        StartupRule::FlushBudget { timeout, stall } => {
            let [timeout, stall] = [timeout, stall].map(format_duration);
            [
                "PROSODY_TIMEOUT".to_owned(),
                "PROSODY_STALL_THRESHOLD".to_owned(),
                format!("timeout {timeout} and the stall threshold {stall} "),
            ]
        }
        StartupRule::RecoveryWindow { window, ttl } => [
            "PROSODY_TRANSACTIONAL_RECOVERY_WINDOW".to_owned(),
            "PROSODY_IDEMPOTENCE_TTL".to_owned(),
            format!(
                "WINDOW {} must be at least {} and at least {} below PROSODY_IDEMPOTENCE_TTL {},",
                format_duration(window),
                format_duration(TRANSACTION_TIMEOUT),
                format_duration(MARGIN),
                format_duration(ttl)
            ),
        ],
        StartupRule::NoProducer => selection("has no transactional producer,"),
        StartupRule::Mode(mode) => selection(&format!("the mode is {mode}, so")),
        StartupRule::Uncommitted(name) => {
            selection(&format!("collection {name} is read-uncommitted,"))
        }
        StartupRule::Ttl(name) => selection(&format!("collection {name} has a TTL,")),
        StartupRule::MaxUncommitted { value, run_length } => [
            "PROSODY_MAX_UNCOMMITTED".to_owned(),
            "PROSODY_MAX_RUN_LENGTH".to_owned(),
            format!(
                "PROSODY_MAX_UNCOMMITTED {value} is below twice PROSODY_MAX_RUN_LENGTH \
                 {run_length},"
            ),
        ],
    }
}

/// What the error line of a selection rule must name: the selection, its
/// `cause`, and the way to remove the selection.
fn selection(cause: &str) -> [String; 3] {
    [
        "PROSODY_TRANSACTIONAL_SENDS_FROM_TOPICS names topics".to_owned(),
        cause.to_owned(),
        "or remove the topics.".to_owned(),
    ]
}

/// Builds a pipeline consumer with monopolization detection on, and shuts it
/// down if it starts. Returns the error of the startup check beside the
/// result of the constructor.
async fn pipeline(
    run_length: usize,
    max_uncommitted: Option<usize>,
    timeout: Option<Duration>,
    selected: bool,
) -> Result<(Option<StartupError>, Result<(), ConsumerError>)> {
    let mut consumer = consumer_config("startup-wiring")?;
    consumer.max_uncommitted = max_uncommitted;
    if selected {
        consumer.transactional_sends_from_topics = consumer.subscribed_topics.clone();
    }
    let mut common = common_config(None)?;
    common.scheduler.max_run_length = Some(run_length);
    common.timeout.timeout = timeout;
    let mut config = pipeline_config()?;
    config.monopolization.enabled = true;
    let checked = startup::check(&consumer, &common, Producer::Missing).err();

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
