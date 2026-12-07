//! The startup check of a consumer, and its call in a mode constructor.

use super::{common_config, consumer_config, pipeline_config};
use crate::JsonCodec;
use crate::consumer::middleware::tests::test_support::ScriptedHandler;
use crate::consumer::{ConsumerError, ConsumerSetup, ProsodyConsumer, startup};
use crate::high_level::config::TriggerStoreConfiguration;
use crate::telemetry::Telemetry;
use color_eyre::Result;
use color_eyre::eyre::{bail, ensure};
use humantime::format_duration;
use quickcheck::{Arbitrary, Gen};
use quickcheck_macros::quickcheck;
use std::time::Duration;

/// A stall threshold and a handler timeout near the edges of the lane-limit
/// rule. Durations count whole nanoseconds, so a quarter can truncate to zero.
#[derive(Clone, Copy, Debug)]
struct Startup {
    stall: Duration,
    /// `None` takes the default timeout of the stall threshold.
    timeout: Option<Duration>,
}

impl Arbitrary for Startup {
    fn arbitrary(g: &mut Gen) -> Self {
        let near = |g: &mut Gen| Duration::from_nanos(u64::from(u8::arbitrary(g) % 8));
        let any = |g: &mut Gen| Duration::from_nanos(u64::arbitrary(g));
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
        Self { stall, timeout }
    }
}

/// The startup check passes exactly when the timeout and the stall threshold
/// give a lane limit above zero. A passed limit is the largest duration whose
/// four times fits in the timeout and in the stall threshold less the
/// timeout. A failed check names both variables and both values.
#[quickcheck]
fn prop_startup_check(input: Startup) -> Result<()> {
    let mut consumer = consumer_config("startup-check")?;
    consumer.stall_threshold = input.stall;
    let mut common = common_config(None)?;
    common.timeout.timeout = input.timeout;
    let stall = input.stall;
    let timeout = common.timeout.effective(stall);
    let quantum = Duration::from_nanos(4);
    let holds = timeout >= quantum && timeout.checked_add(quantum).is_some_and(|end| end <= stall);

    match startup::check(&consumer, &common) {
        Ok(limit) => {
            ensure!(holds, "the check passed {timeout:?} and {stall:?}");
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
            ensure!(!holds, "the check refused {timeout:?} and {stall:?}");
            let text = error.to_string();
            let values = [timeout, stall].map(|value| format_duration(value).to_string());
            let names = ["PROSODY_TIMEOUT", "PROSODY_STALL_THRESHOLD"];
            for part in names
                .iter()
                .copied()
                .chain(values.iter().map(String::as_str))
            {
                ensure!(
                    text.contains(part),
                    "the error {text:?} does not name {part}"
                );
            }
        }
    }
    Ok(())
}

/// A pipeline constructor returns the error of the startup check. One mode is
/// enough, because each mode builds its state through the same check.
#[tokio::test]
async fn pipeline_refuses_a_zero_lane_limit() -> Result<()> {
    let consumer = consumer_config("startup-wiring")?;
    let mut common = common_config(None)?;
    common.timeout.timeout = Some(consumer.stall_threshold);
    let expected = startup::check(&consumer, &common).err();
    let trigger_store = TriggerStoreConfiguration::InMemory;
    let setup = ConsumerSetup {
        consumer: &consumer,
        trigger_store: &trigger_store,
        common: &common,
    };
    let built = ProsodyConsumer::<JsonCodec>::pipeline_consumer(
        setup,
        pipeline_config()?,
        Telemetry::new(),
        ScriptedHandler::success(),
    )
    .await;
    match built {
        Err(ConsumerError::Startup(error)) => {
            ensure!(Some(error) == expected, "the pipeline gave {error}");
            Ok(())
        }
        Ok(built) => {
            built.shutdown().await;
            bail!("the pipeline started with a zero lane limit")
        }
        Err(error) => bail!("the pipeline failed with {error}"),
    }
}
