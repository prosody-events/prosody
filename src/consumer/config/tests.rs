//! Unit tests for consumer-build configuration cross-checks.

use super::{
    CallLimitError, ConsumerConfigurationBuilder, MAX_UNCOMMITTED, TransactionalSendLimits,
    decision_limits,
};
use crate::batch::{Admission, Size, admit};
use crate::decision::limits::Budget;
use crate::test_util::kafka::{consumer, near_bound};
use crate::{ByteSize, Topic};
use color_eyre::Result;
use color_eyre::eyre::ensure;
use quickcheck_macros::quickcheck;
use smallvec::smallvec;
use std::env;
use std::num::{NonZeroU16, NonZeroU64};
use std::process::Command;
use std::time::Duration;
use validator::Validate;

/// The environment variable of `max_concurrent_transactions`.
const CONCURRENCY_VAR: &str = "PROSODY_MAX_CONCURRENT_TRANSACTIONS";

/// The full name of [`the_concurrency_default_follows_its_variable`].
const CONCURRENCY_TEST: &str =
    "consumer::config::tests::the_concurrency_default_follows_its_variable";

/// A builder setter of a millisecond setting.
type Setter = fn(&mut ConsumerConfigurationBuilder, Duration) -> &mut ConsumerConfigurationBuilder;

/// A reader needs Kafka coordinates, but it does not need a topic subscription.
///
/// Falsify: require one subscribed topic in [`ConsumerConfiguration`].
#[test]
fn consumer_configuration_allows_no_topic_subscription() {
    let config = consumer().build();
    assert!(matches!(config, Ok(config) if config.subscribed_topics.is_empty()));
}

/// A byte count from one byte to about 2^63, so the boundaries of every
/// librdkafka byte range stay reachable from quickcheck's small integers.
fn byte_count(exponent: u8, offset: u32) -> ByteSize {
    let bytes = (1_u64 << (exponent % 63)).saturating_add(u64::from(offset));
    ByteSize::new(NonZeroU64::MIN.saturating_add(bytes - 1))
}

/// A partition prefetch is accepted exactly when librdkafka can carry it as a
/// queue limit in whole KiB and as a partition fetch size.
///
/// Falsify: widen the `partition_prefetch` range in [`ConsumerConfiguration`].
#[quickcheck]
fn prop_partition_prefetch_accepts_only_what_librdkafka_carries(
    exponent: u8,
    offset: u32,
) -> Result<bool> {
    let prefetch = byte_count(exponent, offset);
    let config = consumer().partition_prefetch(prefetch).build()?;
    let carried = (1 << 10_u32..=1_000_000_000).contains(&prefetch.get());
    Ok(config.validate().is_ok() == carried)
}

/// A fetch response limit is accepted exactly when librdkafka can carry it:
/// at least its default record limit, and room for 512 bytes of framing in a
/// 32-bit size.
///
/// Falsify: widen the `fetch_max_bytes` range in [`ConsumerConfiguration`].
#[quickcheck]
fn prop_fetch_max_bytes_accepts_only_what_librdkafka_carries(
    exponent: u8,
    offset: u32,
) -> Result<bool> {
    let limit = byte_count(exponent, offset);
    let config = consumer().fetch_max_bytes(limit).build()?;
    let carried = (1_000_000..=u64::from(i32::MAX.unsigned_abs()) - 512).contains(&limit.get());
    Ok(config.validate().is_ok() == carried)
}

/// The validator accepts a millisecond setting exactly when it is at least one
/// whole millisecond and at most the setting's maximum. A shorter duration
/// truncates to zero milliseconds, which has a special meaning.
///
/// Falsify: move either bound in `validate_millis`, raise a maximum, or drop
/// the validator of any setting.
#[quickcheck]
fn prop_millisecond_settings_accept_only_their_range(
    anchor: u8,
    below: bool,
    exponent: u8,
) -> Result<bool> {
    let (day, wait_max) = (Duration::from_hours(24), Duration::from_secs(59));
    let settings: [(Setter, Duration); 4] = [
        (ConsumerConfigurationBuilder::commit_interval, day),
        (ConsumerConfigurationBuilder::statistics_interval, day),
        (ConsumerConfigurationBuilder::fetch_wait, wait_max),
        (ConsumerConfigurationBuilder::stall_threshold, day),
    ];
    for (set, max) in settings {
        let value = near_bound(Duration::from_millis(1), max, anchor, below, exponent);
        let config = set(&mut consumer(), value).build()?;
        let carried = value.as_millis() >= 1 && value <= max;
        if config.validate().is_ok() != carried {
            return Ok(false);
        }
    }
    Ok(true)
}

/// `max_uncommitted` is accepted exactly from 1 to [`MAX_UNCOMMITTED`].
///
/// Falsify: widen the `max_uncommitted` range in [`ConsumerConfiguration`].
#[quickcheck]
fn prop_max_uncommitted_accepts_only_its_range(upper: bool, delta: i8) -> Result<bool> {
    let bound = if upper { MAX_UNCOMMITTED } else { 1 };
    let value = bound.saturating_add_signed(isize::from(delta % 3));
    let config = consumer().max_uncommitted(value).build()?;
    Ok(config.validate().is_ok() == (1..=MAX_UNCOMMITTED).contains(&value))
}

/// The defaults survive their own validation, so a consumer that configures
/// nothing builds. No topic sends transactionally, two transactions can run
/// at once, and the default call limits equal the batch targets.
///
/// Falsify: select a topic by default, or raise a default call limit.
#[test]
fn the_defaults_validate() -> Result<()> {
    let config = consumer().build()?;
    assert!(
        config.transactional_sends_from_topics.is_empty(),
        "no selection"
    );
    config.validate()?;
    assert_eq!(
        config.max_concurrent_transactions.get(),
        2,
        "two transactions"
    );
    let limits = config.transactional_send_limits()?;
    assert_eq!(
        (
            limits.call_records,
            limits.call_bytes,
            limits.call_decision_bytes
        ),
        (
            limits.target_records,
            limits.target_bytes,
            limits.target_decision_bytes
        ),
        "the default call limits are the targets"
    );
    Ok(())
}

/// The builder takes `max_concurrent_transactions` from
/// `PROSODY_MAX_CONCURRENT_TRANSACTIONS` when the caller does not set it. It
/// rejects a value that is not a positive `u16`, such as zero. Without the
/// variable, the default is 2.
///
/// Falsify: read another variable, or change the default.
#[test]
fn the_concurrency_default_follows_its_variable() -> Result<()> {
    let variable = env::var(CONCURRENCY_VAR).ok();
    let expected = match &variable {
        None => NonZeroU16::new(2),
        Some(value) => value.parse::<NonZeroU16>().ok(),
    };
    let built = consumer().build().ok();
    let actual = built.map(|config| config.max_concurrent_transactions);
    ensure!(
        actual == expected,
        "{CONCURRENCY_VAR}={variable:?} built {actual:?}, expected {expected:?}"
    );
    Ok(())
}

/// Runs [`the_concurrency_default_follows_its_variable`] in a child process
/// for each value of the variable. A test must not change the environment of
/// its own process. The child must report one passed test, so a wrong test
/// name cannot pass.
///
/// Falsify: accept zero for `max_concurrent_transactions`.
#[test]
fn the_concurrency_variable_sets_the_default_and_rejects_zero() -> Result<()> {
    for value in ["1", "7", "65535", "0", "65536", "-1"] {
        let output = Command::new(env::current_exe()?)
            .args([CONCURRENCY_TEST, "--exact", "--test-threads=1"])
            .env(CONCURRENCY_VAR, value)
            .output()?;
        let stdout = String::from_utf8_lossy(&output.stdout);
        ensure!(
            output.status.success() && stdout.contains("1 passed"),
            "{CONCURRENCY_VAR}={value}: {stdout}{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    Ok(())
}

/// The builder accepts a transactional selection exactly when each selected
/// topic is subscribed, appears once, and is not a pattern. Short lists over
/// four names make each rule decide often.
///
/// Falsify: drop any one of the three checks.
#[quickcheck]
fn prop_transactional_selection_accepts_only_subscribed_topics(
    subscribed: Vec<u8>,
    selected: Vec<u8>,
) -> Result<bool> {
    let topic = |index: u8| ["a", "b", "c", "^a"][usize::from(index % 4)].to_owned();
    let subscribed: Vec<String> = subscribed.into_iter().take(3).map(topic).collect();
    let selected: Vec<String> = selected.into_iter().take(3).map(topic).collect();
    let accepted = selected.iter().enumerate().all(|(index, name)| {
        !name.starts_with('^')
            && subscribed.contains(name)
            && !selected.iter().skip(index + 1).any(|later| later == name)
    });

    let config = consumer()
        .subscribed_topics(subscribed)
        .transactional_sends_from_topics(selected)
        .build()?;
    Ok(config.validate().is_ok() == accepted)
}

/// The effective limits that a model computes in 128-bit integers from the
/// design rules, or `None` for settings that Prosody must reject.
fn model_limits(records: usize, bytes: u64, ready: usize) -> Option<TransactionalSendLimits> {
    let (mib, extra) = (
        1_u128 << 20_u32,
        u128::try_from(records).ok()?.checked_sub(1_024)?,
    );
    let decision = usize::try_from(65_536 + 32 * extra).ok()?;
    let call_bytes = usize::try_from(bytes).ok()?;
    (u128::from(bytes) >= 8 * mib).then(|| TransactionalSendLimits {
        target_records: 1_024,
        target_bytes: 8 << 20_u32,
        target_decision_bytes: 65_536,
        call_records: records,
        call_bytes,
        call_decision_bytes: decision,
        queue_records: records.max(8_192),
        queue_bytes: call_bytes.max(64 << 20_u32),
        destinations: 32,
        ready_runs: ready.min(64),
    })
}

/// The builder accepts per-call limits exactly when the model accepts them,
/// and `transactional_send_limits` returns the model's limits. The values
/// cover each bound at equality and one unit on either side: the targets,
/// the largest count whose decision size fits in a `usize`, and the client
/// queue floors.
///
/// Falsify: change the pointer width, drop a target check, take the call
/// count as the queue count, or let the decision size wrap.
#[quickcheck]
fn prop_transactional_limits_match_their_model(
    record_anchor: u8,
    record_delta: i8,
    byte_anchor: u8,
    byte_delta: i8,
    uncommitted: Option<u16>,
) -> Result<()> {
    let largest = 1_024 + (usize::MAX - 65_536) / 32;
    let records = [1_024, 8_192, 10_000, 16_384, largest][usize::from(record_anchor % 5)]
        .saturating_add_signed(isize::from(record_delta % 3));
    let bytes = [8_u64 << 20_u32, 16 << 20_u32, 64 << 20_u32][usize::from(byte_anchor % 3)]
        .saturating_add_signed(i64::from(byte_delta % 3));
    let bytes = NonZeroU64::new(bytes).unwrap_or(NonZeroU64::MIN);
    let uncommitted = uncommitted.map(|value| usize::from(value) % MAX_UNCOMMITTED + 1);

    let config = consumer()
        .max_transactional_sends_per_call(records)
        .max_transactional_bytes_per_call(ByteSize::new(bytes))
        .max_uncommitted(uncommitted)
        .build()?;
    let model = model_limits(records, bytes.get(), uncommitted.unwrap_or(64));
    let valid = config.validate().is_ok();
    ensure!(
        valid == model.is_some(),
        "the builder gives valid {valid} for {records} records and {bytes} bytes, not {}",
        model.is_some()
    );
    let limits = config.transactional_send_limits().ok();
    ensure!(
        limits == model,
        "the client limits are {limits:?}, not the model limits {model:?}"
    );
    Ok(())
}

/// `check_call` accepts a call exactly when its records, bytes and
/// destinations each fit, and otherwise names the first limit in that order
/// with the required and available amounts. Each amount sits at a limit, one
/// unit over, or below it, so a call can fit by count and fail by bytes.
///
/// Falsify: drop or loosen any one comparison in the admission `check_call`,
/// or pass a target in place of a call limit.
#[quickcheck]
fn prop_call_check_reports_the_first_exceeded_limit(
    extra_records: u16,
    deltas: (i8, i8, i8),
) -> Result<bool> {
    let records = 1_024 + usize::from(extra_records);
    let limits = consumer()
        .max_transactional_sends_per_call(records)
        .build()?
        .transactional_send_limits()?;
    let near = |limit: usize, delta: i8| limit.saturating_add_signed(isize::from(delta % 3));
    let call = (
        near(records, deltas.0),
        near(8 << 20_u32, deltas.1),
        near(32, deltas.2),
    );

    let model = if call.0 > records {
        Err(CallLimitError::Records {
            required: call.0,
            available: records,
        })
    } else if call.1 > 8 << 20_u32 {
        Err(CallLimitError::Bytes {
            required: call.1,
            available: 8 << 20_u32,
        })
    } else if call.2 > 32 {
        Err(CallLimitError::Destinations {
            required: call.2,
            available: 32,
        })
    } else {
        Ok(())
    };
    Ok(limits.check_call(call.0, call.1, call.2) == model)
}

/// The design figures: 10,000 sends allow a decision of 352,768 bytes, and the
/// candidate maximum of 16,384 sends and 16 MiB resolves. A test only uses
/// the candidate. Prosody sets no supported maximum yet.
///
/// Falsify: change the pointer width or the target decision size.
#[test]
fn large_calls_resolve_the_design_figures() -> Result<()> {
    let required = consumer()
        .max_transactional_sends_per_call(10_000_usize)
        .build()?;
    let limits = required.transactional_send_limits()?;
    assert_eq!(limits.call_decision_bytes, 352_768, "10,000 sends");
    assert_eq!(
        (limits.queue_records, limits.queue_bytes),
        (10_000, 64 << 20_u32),
        "queue"
    );

    let candidate = consumer()
        .max_transactional_sends_per_call(16_384_usize)
        .max_transactional_bytes_per_call("16 MiB".parse::<ByteSize>()?)
        .build()?;
    candidate.validate()?;
    let limits = candidate.transactional_send_limits()?;
    assert_eq!(
        limits.call_decision_bytes,
        65_536 + 32 * 15_360,
        "16,384 sends"
    );
    assert_eq!(limits.call_bytes, 16 << 20_u32, "16 MiB");
    Ok(())
}

/// At the candidate ceilings of 16,384 records and 16 MiB, the preflight
/// `check_call` and admission give the same answer. A call at both ceilings
/// fits. One record more, or one byte more, fails before any decision, with
/// the required and the available amount.
///
/// Falsify: let the preflight allow one record more than admission.
#[test]
fn the_candidate_ceilings_agree_with_admission() -> Result<()> {
    let (records, bytes) = (16_384_usize, 16_usize << 20_u32);
    let config = consumer()
        .max_transactional_sends_per_call(records)
        .max_transactional_bytes_per_call("16 MiB".parse::<ByteSize>()?)
        .build()?;
    config.validate()?;
    let preflight = config.transactional_send_limits()?;
    let limits = decision_limits(&config)?;

    let over_records = CallLimitError::Records {
        required: records + 1,
        available: records,
    };
    let over_bytes = CallLimitError::Bytes {
        required: bytes + 1,
        available: bytes,
    };
    let cases = [
        (records, bytes, Ok(())),
        (records + 1, bytes, Err(over_records)),
        (records, bytes + 1, Err(over_bytes)),
    ];
    for (records, bytes, expected) in cases {
        let run = Size::run(
            Budget { records, bytes },
            0,
            smallvec![Topic::from("notifications")],
        );
        let admitted = match admit(limits, &Size::empty(), run) {
            Admission::Reject(error) => Err(error),
            Admission::Alone(_) | Admission::Queue(_) | Admission::Join(_) => Ok(()),
        };
        let checked = preflight.check_call(records, bytes, 1);
        ensure!(
            checked == expected && admitted == expected,
            "{records} records of {bytes} bytes: the preflight gave {checked:?}, admission \
             {admitted:?}, expected {expected:?}"
        );
    }
    Ok(())
}
