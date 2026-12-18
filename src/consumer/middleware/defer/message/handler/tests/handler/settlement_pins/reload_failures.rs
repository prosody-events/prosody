use super::*;
use crate::batch::{AttemptError, Flushed};
use crate::consumer::middleware::deduplication::DeduplicationError;
use crate::consumer::middleware::defer::message::handler::{Completed, Reload};
use crate::consumer::middleware::defer::message::store::MessageRetryCompletionResult;
use crate::consumer::middleware::run::Outputs;
use crate::consumer::middleware::tests::test_support::faults::retry;
use crate::timers::datetime::CompactDateTimeError;
use std::convert::Infallible;
use std::future::ready;
use std::num::NonZeroUsize;

#[tokio::test]
async fn reload_permanent_failure_records_the_reloaded_id() -> Result<()> {
    let fx = Fixture::new()?;
    let expected = fx.seed_message(0);
    fx.defer_store
        .defer_first_message(&Key::from(KEY), 0)
        .await?;

    let (session, cell_store, _dirty, recorded) = fx.session(timer_event())?;
    let scope = EventStateScope::new(session);
    let context = MockEventContext::new().with_session(scope.handle());
    let (timer, committed, _aborted) = RecordingTimer::new(defer_trigger());

    fx.leaf.fail_next(ErrorCategory::Permanent);
    EventHandler::on_timer(&fx.handler, context, timer, DemandType::Normal).await;

    assert_eq!(
        recorded.lock().clone(),
        vec![expected],
        "a permanently-failed reload records the reloaded message's id",
    );
    assert_eq!(
        committed_json_value(&cell_store, fx.registry_key.clone(), "cart").await?,
        None,
        "permanent reload failure stages nothing",
    );
    assert_eq!(
        fx.defer_store.is_deferred(&Key::from(KEY)).await?,
        None,
        "the commit hook removes the rejected message",
    );
    assert_eq!(committed.load(Ordering::SeqCst), 1, "the trigger commits");
    Ok(())
}

/// A failed retry timer write leaves the queue head in place. The retry
/// re-dispatch reloads that head again. The settle boundary records the head
/// the final attempt loaded.
#[tokio::test(start_paused = true)]
async fn retry_redispatch_reloads_the_unchanged_head() -> Result<()> {
    let fx = Fixture::new()?;
    let expected = fx.seed_message(0);
    fx.seed_message(1);
    fx.defer_store
        .defer_first_message(&Key::from(KEY), 0)
        .await?;
    fx.defer_store
        .defer_additional_message(&Key::from(KEY), 1)
        .await?;

    let (session, _cell_store, _dirty, recorded) = fx.session(timer_event())?;
    let scope = EventStateScope::new(session);
    // Poison the FIRST timer op: attempt 1 reloads M1 and the leaf
    // succeeds, then the cover fails Transient. The outer retry
    // re-dispatches and attempt 2 reloads M1.
    let context = MockEventContext::new()
        .with_session(scope.handle())
        .with_timer_failures(1, ErrorCategory::Transient);
    let (timer, committed, _aborted) = RecordingTimer::new(defer_trigger());

    let retry_handler = retry(fx.handler.clone())?;
    EventHandler::on_timer(&retry_handler, context, timer, DemandType::Normal).await;

    assert_eq!(
        fx.leaf.processed(),
        vec![0, 0],
        "the failed timer write kept the head, so attempt 2 reloaded M1",
    );
    assert_eq!(
        recorded.lock().clone(),
        vec![expected],
        "the marker records under the head the final attempt loaded",
    );
    assert_eq!(
        fx.defer_store
            .get_next_deferred_message(&Key::from(KEY))
            .await?,
        Some((1, 0)),
        "only the commit hook of the final attempt removes M1",
    );
    assert_eq!(committed.load(Ordering::SeqCst), 1, "the trigger commits");
    Ok(())
}

/// Store double for the classification table only: its `Error` is
/// constructible (unlike the memory store's `Infallible`), so the
/// `DeferError::Store` row can be exercised. `settlement()` is a pure
/// function of the result value, so no store method ever runs.
#[derive(Clone)]
struct TableStore;

impl MessageDeferStore for TableStore {
    type Error = StagingError;

    fn defer_first_message(
        &self,
        _key: &Key,
        _offset: Offset,
    ) -> impl Future<Output = Result<(), StagingError>> {
        ready(Ok(()))
    }

    fn get_next_deferred_message(
        &self,
        _key: &Key,
    ) -> impl Future<Output = Result<Option<(Offset, u32)>, StagingError>> {
        ready(Ok(None))
    }

    fn append_deferred_message(
        &self,
        _key: &Key,
        _offset: Offset,
    ) -> impl Future<Output = Result<(), StagingError>> {
        ready(Ok(()))
    }

    fn offsets_after(
        &self,
        _key: &Key,
        _after: Offset,
        _limit: NonZeroUsize,
        _into: &mut (impl Extend<Offset> + Send),
    ) -> impl Future<Output = Result<(), StagingError>> {
        ready(Ok(()))
    }

    fn complete_through(
        &self,
        _key: &Key,
        _through: Offset,
        _retry_count: u32,
    ) -> impl Future<Output = Result<MessageRetryCompletionResult, StagingError>> {
        ready(Ok(MessageRetryCompletionResult::Completed))
    }

    fn set_retry_count(
        &self,
        _key: &Key,
        _retry_count: u32,
    ) -> impl Future<Output = Result<(), StagingError>> {
        ready(Ok(()))
    }

    fn delete_key(&self, _key: &Key) -> impl Future<Output = Result<(), StagingError>> {
        ready(Ok(()))
    }
}

/// The stack whose settlement the table classifies.
type Subject = MessageDeferHandler<
    DeduplicationHandler<LeafHandler<StagingLeaf>, MemoryDeduplicationStore>,
    TableStore,
    MemoryLoader<Value>,
    AlwaysDefer,
>;

/// The error of the leaf of [`Subject`].
type LeafErr = AttemptError<StagingError, (), Infallible>;

/// The output of [`Subject`].
type Out = MessageDeferOutput<Option<Flushed<(), ()>>, DeduplicationError<LeafErr>>;

/// The error of [`Subject`].
type TableErr = DeferError<StagingError, DeduplicationError<LeafErr>, MemoryLoaderError, Completed>;

/// A row of the classification table: a label, a result, and its settlement.
type Row = (&'static str, Result<Out, TableErr>, Settlement);

/// The settlement classification table for the message-defer wrapper:
/// every Output and error variant. The delegating rows are proven to
/// delegate by routing through the dedup wrapper's own table (`Inner
/// None` reaches dedup's `Bypassed`, never a hardcoded `Final`).
#[test]
fn settlement_classification_table() {
    for (label, result, expected) in output_rows().into_iter().chain(error_rows()) {
        assert_eq!(Subject::settlement(result.as_ref()), expected, "{label}");
    }
}

/// A completion token of the table's key.
fn token() -> Completed {
    Completed::for_test(Key::from(KEY), 0)
}

/// The rows of each output variant.
fn output_rows() -> Vec<Row> {
    let reloaded = |first, rest| {
        let outputs = Outputs { first, rest };
        Ok(MessageDeferOutput::Reloaded(Reload {
            outputs,
            discarded: None,
            completed: token(),
        }))
    };
    vec![
        (
            "Inner(Some) delegates through dedup to the leaf's Final",
            Ok(MessageDeferOutput::Inner(Some(Flushed::default()))),
            Settlement::Final,
        ),
        (
            "Inner(None) delegates to dedup's Bypassed (dedup hit)",
            Ok(MessageDeferOutput::Inner(None)),
            Settlement::Bypassed,
        ),
        (
            "Reloaded(Some) delegates through dedup to the leaf's Final",
            reloaded(Some(Flushed::default()), Vec::new()),
            Settlement::Final,
        ),
        (
            "Reloaded(None) delegates to dedup's Bypassed (dedup hit)",
            reloaded(None, Vec::new()),
            Settlement::Bypassed,
        ),
        (
            "A reload run classifies its first output, which carries the flush",
            reloaded(Some(Flushed::default()), vec![None]),
            Settlement::Final,
        ),
        (
            "A reload run whose first output is a dedup hit is Bypassed",
            reloaded(None, vec![Some(Flushed::default())]),
            Settlement::Bypassed,
        ),
        (
            "Skipped is Bypassed (the message cannot load)",
            Ok(MessageDeferOutput::Skipped(token())),
            Settlement::Bypassed,
        ),
        (
            "Deferred is Bypassed (parked for retry)",
            Ok(MessageDeferOutput::Deferred(DeduplicationError::Inner(
                AttemptError::Handler(StagingError(ErrorCategory::Transient)),
            ))),
            Settlement::Bypassed,
        ),
        (
            "NoInner is Bypassed (queued behind / load handled)",
            Ok(MessageDeferOutput::NoInner),
            Settlement::Bypassed,
        ),
    ]
}

/// The rows of each error variant.
fn error_rows() -> Vec<Row> {
    vec![
        (
            "Handler(Inner leaf error) delegates to Final",
            Err(DeferError::Handler(DeduplicationError::Inner(
                AttemptError::Handler(StagingError(ErrorCategory::Permanent)),
            ))),
            Settlement::Final,
        ),
        (
            "Rejected(Inner leaf error) delegates to Final",
            Err(DeferError::Rejected(
                DeduplicationError::Inner(AttemptError::Handler(StagingError(
                    ErrorCategory::Permanent,
                ))),
                token(),
            )),
            Settlement::Final,
        ),
        (
            "Rejected(dedup Store) delegates to dedup's Bypassed",
            Err(DeferError::Rejected(
                DeduplicationError::Store(Box::new(StagingError(ErrorCategory::Permanent))),
                token(),
            )),
            Settlement::Bypassed,
        ),
        (
            "Handler(dedup Store) delegates to dedup's Bypassed",
            Err(DeferError::Handler(DeduplicationError::Store(Box::new(
                StagingError(ErrorCategory::Transient),
            )))),
            Settlement::Bypassed,
        ),
        (
            "Store rescue failure is Bypassed",
            Err(DeferError::Store(StagingError(ErrorCategory::Transient))),
            Settlement::Bypassed,
        ),
        (
            "Timer rescue failure is Bypassed",
            Err(DeferError::Timer(Box::new(StagingError(
                ErrorCategory::Transient,
            )))),
            Settlement::Bypassed,
        ),
        (
            "Loader rescue failure is Bypassed",
            Err(DeferError::Loader(MemoryLoaderError::Closed)),
            Settlement::Bypassed,
        ),
        (
            "CompactTime (backoff computation, Permanent) is Bypassed",
            Err(DeferError::CompactTime(CompactDateTimeError::OutOfRange)),
            Settlement::Bypassed,
        ),
    ]
}
