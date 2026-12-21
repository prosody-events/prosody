//! Tests of the flush of held sends against the model producer: a stop
//! signal during a delivery, the failure that a flush returns, and the flush
//! of a refused call.

use super::model::{Model, ModelError, Reply, record};
use super::{Context, KEY, TOPIC};
use crate::batch::held::{HeldWork, Sends};
use crate::batch::signal::Canceller;
use crate::batch::tests::paused;
use crate::batch::{BatchAccessError, CallLimitError, PhaseFailure, Weight};
use crate::consumer::middleware::tests::test_support::MockEventContext;
use crate::coordinator::Plan;
use crate::error::{ClassifyError, ErrorCategory};
use color_eyre::eyre::{Result, ensure};
use quickcheck::{QuickCheck, TestResult};
use std::pin::pin;
use std::time::Duration;
use uuid::Uuid;

/// A delivery that is ready when the signal fires completes, so the broker
/// confirms its record.
///
/// The signal fires while the second record waits for queue room. The delivery
/// of the first record then wakes once. The wait sees the signal before the
/// delivery is ready.
#[tokio::test]
async fn a_ready_delivery_outlives_the_signal() -> Result<()> {
    let context: Context = MockEventContext::new().with_shutdown();
    let mut sends = Sends::default();
    sends.push(record(TOPIC.into(), KEY, 0));
    sends.push(record(TOPIC.into(), KEY, 1));
    let model = Model::new(&[Reply::Delivers(0), Reply::Full], None);
    let clock = Canceller::default();
    let flush = pin!(sends.flush(&model, clock.signal()));
    let stopped = clock.watch(&context, Duration::ZERO, flush).await;
    ensure!(stopped.is_err(), "the flush did not stop");
    let confirmed = model.confirmed();
    ensure!(confirmed == [0], "the broker confirmed {confirmed:?}");
    Ok(())
}

/// A delivery that is not ready when the signal fires has an unknown result,
/// so the flush fails `Stopped`.
#[tokio::test(start_paused = true)]
async fn an_unready_delivery_fails_the_flush() -> Result<()> {
    let context: Context = MockEventContext::new().with_shutdown();
    let mut sends = Sends::default();
    sends.push(record(TOPIC.into(), KEY, 0));
    let model = Model::new(&[Reply::Delivers(1)], None);
    let clock = Canceller::default();
    let flush = pin!(sends.flush(&model, clock.signal()));
    let stopped = clock.watch(&context, Duration::ZERO, flush).await;
    ensure!(
        stopped == Err(ModelError::Stopped),
        "the flush gave {stopped:?}"
    );
    ensure!(
        model.confirmed().is_empty(),
        "the broker confirmed the record"
    );
    Ok(())
}

/// A handler that ignores [`BatchAccessError::CallLimit`] still fails the
/// flush of its attempt. The flush sends no record, also none of an earlier
/// call, so it neither prepares an empty transaction nor drops a record. The
/// refused call holds none of its own records.
///
/// Each call fits a limit of one record alone. The second call does not fit
/// in the transaction of the first, so its first push is refused.
#[tokio::test]
async fn an_ignored_call_limit_fails_the_flush() -> Result<()> {
    let context: Context = MockEventContext::new();
    let one = Weight {
        records: 1,
        bytes: usize::MAX,
    };
    let limit = Some((one, 1));
    let mut held = HeldWork::default();
    held.start_call(Uuid::from_u128(1));
    held.push(record(TOPIC.into(), KEY, 0), limit)?;
    held.close_call();
    held.start_call(Uuid::from_u128(2));
    let refused = held.push(record(TOPIC.into(), KEY, 1), limit);
    ensure!(
        matches!(
            refused,
            Err(BatchAccessError::CallLimit(CallLimitError::Run))
        ),
        "the push over the transaction gave {refused:?}, not CallLimit(Run)"
    );

    let model = Model::new(&[], None);
    let unflushed = held.take_unflushed();
    let failure: Option<PhaseFailure<ModelError>> = unflushed
        .flush(
            &context,
            &model,
            Canceller::default().signal(),
            Some(Plan::Attempt { later: 0 }),
        )
        .await;
    ensure!(
        matches!(
            failure,
            Some(PhaseFailure::HeldWork {
                category: ErrorCategory::Transient,
                ..
            })
        ),
        "the flush after an ignored CallLimit gave {failure:?}"
    );
    let flushes = model.flushes();
    ensure!(
        flushes.is_empty() && model.confirmed().is_empty(),
        "the flush after an ignored CallLimit sent {flushes:?}"
    );
    Ok(())
}

/// A failed flush returns its most severe failure, and the earliest one of
/// equal severity. A failed enqueue ends the enqueues, and it comes before
/// each failed delivery.
#[test]
fn prop_flush_returns_the_worst_failure() {
    QuickCheck::new()
        .quickcheck((|replies| paused(worst_failure(replies))) as fn(Vec<Reply>) -> TestResult);
}

/// Flushes one record for each of `replies`. A full queue fails immediately.
async fn worst_failure(replies: Vec<Reply>) -> Result<()> {
    let mut sends = Sends::default();
    for tag in 0..replies.len() {
        sends.push(record(TOPIC.into(), KEY, u8::try_from(tag)?));
    }
    let model = Model::new(&replies, Some(Duration::ZERO));
    let flushed = sends.flush(&model, Canceller::default().signal()).await;

    let stop = replies
        .iter()
        .position(|answer| matches!(answer, Reply::Full | Reply::Failed));
    let enqueue = stop.map(|at| match replies[at] {
        Reply::Full => ModelError::Full,
        _ => ModelError::Failed,
    });
    let lost = replies[..stop.unwrap_or(replies.len())]
        .iter()
        .filter(|answer| matches!(answer, Reply::Fails(_)))
        .map(|_| ModelError::Lost);
    // `max_by_key` keeps the last maximum, so the reverse order keeps the
    // earliest one.
    let expected = (enqueue.into_iter().chain(lost))
        .rev()
        .max_by_key(|error| error.classify_error().severity());
    ensure!(
        flushed.as_ref().err() == expected.as_ref(),
        "{replies:?} gave {flushed:?}, expected {expected:?}"
    );
    Ok(())
}
