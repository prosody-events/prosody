//! Scheduler settlement classification: the admission split between
//! delegated inner results and the pre-inner permit rejection.

use color_eyre::eyre::{Result, ensure};
use validator::Validate;

use super::dispatch::DispatchError;
use super::{SchedulerConfiguration, SchedulerError, SchedulerHandler};
use crate::consumer::middleware::tests::test_support::{
    BypassedHandler, ScriptedHandler, TestError,
};
use crate::consumer::middleware::{Settlement, SettlementHandler};
use crate::error::ErrorCategory;

/// The settlement classification table: inner results delegate; a permit
/// rejection (pre-inner) is `Bypassed`. Delegation is proven against a
/// `Bypassed`-classifying probe.
#[test]
fn settlement_classification_table() {
    type Subject = SchedulerHandler<ScriptedHandler>;
    type Probe = SchedulerHandler<BypassedHandler>;
    type TableErr = SchedulerError<TestError>;

    let rows: Vec<(&str, Result<(), TableErr>, Settlement)> = vec![
        (
            "Ok delegates to the leaf's Final",
            Ok(()),
            Settlement::Final,
        ),
        (
            "Handler delegates to the leaf's Final",
            Err(SchedulerError::Handler(TestError(ErrorCategory::Permanent))),
            Settlement::Final,
        ),
        (
            "PermitAcquisition (pre-inner admission) is Bypassed",
            Err(SchedulerError::PermitAcquisition(DispatchError::Shutdown)),
            Settlement::Bypassed,
        ),
    ];
    for (label, result, expected) in rows {
        assert_eq!(Subject::settlement(result.as_ref()), expected, "{label}");
    }

    // Delegation proof: over a Bypassed-classifying inner the delegating
    // rows stay Bypassed.
    let ok: Result<(), TableErr> = Ok(());
    assert_eq!(Probe::settlement(ok.as_ref()), Settlement::Bypassed);
    let inner_err: Result<(), TableErr> =
        Err(SchedulerError::Handler(TestError(ErrorCategory::Permanent)));
    assert_eq!(Probe::settlement(inner_err.as_ref()), Settlement::Bypassed);
}

/// The run limit accepts 1 to 512, or no value, and rejects every other
/// value.
#[test]
fn max_run_length_accepts_1_to_512() -> Result<()> {
    for limit in (0..=1_024).chain([usize::MAX]) {
        let config = SchedulerConfiguration::builder()
            .max_run_length(limit)
            .build()?;
        ensure!(
            config.validate().is_ok() == (1..=512).contains(&limit),
            "the validator gave the wrong answer for {limit}"
        );
    }
    let unset = SchedulerConfiguration::builder()
        .max_run_length(None)
        .build()?;
    ensure!(unset.validate().is_ok(), "the validator rejected no value");
    Ok(())
}
