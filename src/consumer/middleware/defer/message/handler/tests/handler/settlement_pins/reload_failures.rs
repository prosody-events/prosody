use super::*;
use crate::batch::{AttemptError, Flushed};
use crate::consumer::middleware::deduplication::DeduplicationError;
use crate::consumer::middleware::defer::message::handler::{Completed, Reload};
use crate::consumer::middleware::defer::message::store::MessageRetryCompletionResult;
use crate::consumer::middleware::run::{Again, Fire, FireHandler, Fired, Outputs, abandons};
use crate::consumer::middleware::tests::test_support::faults::retry;
use crate::consumer::partition::{Runs, ShutdownPhase};
use crate::timers::datetime::CompactDateTimeError;
use color_eyre::eyre::OptionExt;
use std::convert::Infallible;
use std::future::ready;
use std::num::NonZeroUsize;
use tokio::sync::watch;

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

/// A failure of the first replacement timer write after the handler
/// succeeded. `applied` means the write applied before the error, as a write
/// whose acknowledgment is lost does.
#[derive(Clone, Copy, Debug)]
struct WriteFault {
    category: ErrorCategory,
    applied: bool,
}

/// What one fire of the fixture key left behind.
#[derive(Debug, PartialEq)]
struct Left {
    /// The queue head and its retry count.
    head: Option<(Offset, u32)>,
    /// The offsets that the leaf processed so far.
    processed: Vec<Offset>,
    /// The dedup ids that settle recorded.
    recorded: Vec<Uuid>,
    /// The replacement retry timers.
    replacements: usize,
    /// The commits and the aborts of the fired trigger.
    commits: usize,
    aborts: usize,
}

impl WriteFault {
    /// Each category, with the write before and after it applied.
    fn all() -> impl Iterator<Item = Self> {
        [
            ErrorCategory::Transient,
            ErrorCategory::Permanent,
            ErrorCategory::Terminal,
        ]
        .into_iter()
        .flat_map(|category| [false, true].map(|applied| Self { category, applied }))
    }

    /// Only a transient failure retries. Any other failure abandons the fire.
    fn abandons(self) -> bool {
        self.category != ErrorCategory::Transient
    }

    /// `context`, whose first timer write fails with this fault.
    fn inject(self, context: MockEventContext) -> MockEventContext {
        if self.applied {
            context.with_lost_timer_acks(1, self.category)
        } else {
            context.with_timer_failures(1, self.category)
        }
    }
}

/// A fixture whose queue holds `offsets`, each with a loaded message.
async fn queued(offsets: [Offset; 2]) -> Result<Fixture> {
    let fx = Fixture::new()?;
    let key = Key::from(KEY);
    for offset in offsets {
        fx.seed_message(offset);
    }
    fx.defer_store.defer_first_message(&key, offsets[0]).await?;
    fx.defer_store
        .defer_additional_message(&key, offsets[1])
        .await?;
    Ok(fx)
}

impl Fixture {
    /// Fires the retry trigger of the key once as a single reload, through
    /// the real outer retry and settle, on a context that `fault` prepares.
    async fn fire_alone(&self, fault: Option<WriteFault>) -> Result<Left> {
        let (session, _cells, _dirty, recorded) = self.session(timer_event())?;
        let scope = EventStateScope::new(session);
        let timers = fault.map_or_else(MockEventContext::new, |fault| {
            fault.inject(MockEventContext::new())
        });
        let context = timers.clone().with_session(scope.handle());
        let (timer, commits, aborts) = RecordingTimer::new(defer_trigger());

        EventHandler::on_timer(
            &retry(self.handler.clone())?,
            context,
            timer,
            DemandType::Normal,
        )
        .await;
        scope.end().await;

        let key = Key::from(KEY);
        Ok(Left {
            head: self.defer_store.get_next_deferred_message(&key).await?,
            processed: self.leaf.processed(),
            recorded: recorded.lock().clone(),
            replacements: timers.durable_scheduled(TimerType::DeferredMessage).len(),
            commits: commits.load(Ordering::SeqCst),
            aborts: aborts.load(Ordering::SeqCst),
        })
    }
}

/// A failed replacement timer write never consumes the last trigger of a
/// nonempty queue. A transient failure retries, and the final attempt
/// commits. Any other failure abandons the fire, whether the write applied or
/// not. Then a restart fires the kept trigger with no new live message, and
/// the head completes.
#[tokio::test(start_paused = true)]
async fn failed_replacement_write_keeps_the_trigger() -> Result<()> {
    for fault in WriteFault::all() {
        let fx = queued([0, 1]).await?;
        let completed = Left {
            head: Some((1, 0)),
            processed: vec![0, 0],
            recorded: vec![message_id(0)],
            replacements: 1,
            commits: 1,
            aborts: 0,
        };

        let left = fx.fire_alone(Some(fault)).await?;
        if !fault.abandons() {
            assert_eq!(left, completed, "{fault:?}");
            continue;
        }
        let kept = Left {
            head: Some((0, 0)),
            processed: vec![0],
            recorded: Vec::new(),
            replacements: usize::from(fault.applied),
            commits: 0,
            aborts: 1,
        };
        assert_eq!(left, kept, "{fault:?}");
        assert_eq!(fx.fire_alone(None).await?, completed, "{fault:?} restart");
    }
    Ok(())
}

/// A reload run of two whose replacement timer write fails keeps the trigger.
/// A transient failure runs the head alone, under the retry policy. Any other
/// failure abandons the attempt with a terminal error, whether the write
/// applied or not. The queue keeps both messages, and a restart with no new
/// live message settles the run.
#[tokio::test(start_paused = true)]
async fn failed_run_replacement_write_keeps_the_trigger() -> Result<()> {
    for fault in WriteFault::all() {
        let fx = queued([0, 1]).await?;
        let fired = fx.fire_run(Some(fault)).await?;
        let kept = match fired {
            Fired::Again(_, Again::Alone) => !fault.abandons(),
            Fired::Abandoned(results) => fault.abandons() && results.iter().any(abandons),
            Fired::Settle(_) | Fired::Again(..) => false,
        };
        assert!(
            kept,
            "{fault:?} did not keep the trigger as its category requires"
        );
        assert_eq!(
            fx.defer_store
                .get_next_deferred_message(&Key::from(KEY))
                .await?,
            Some((0, 0)),
            "{fault:?}",
        );
        assert_eq!(fx.leaf.processed(), vec![0, 1], "{fault:?}");

        let restart = fx.fire_run(None).await?;
        assert!(
            matches!(restart, Fired::Settle(Ok(MessageDeferOutput::Reloaded(_)))),
            "{fault:?}: the restart settles the run",
        );
    }
    Ok(())
}

impl Fixture {
    /// One run attempt of up to two messages for a fire of the retry trigger
    /// of the key, through the real outer retry, on a context that `fault`
    /// prepares.
    async fn fire_run(&self, fault: Option<WriteFault>) -> Result<Fired<PinOut, PinErr>> {
        let (session, ..) = self.session(timer_event())?;
        let scope = EventStateScope::new(session);
        let context = fault
            .map_or_else(MockEventContext::new, |fault| {
                fault.inject(MockEventContext::new())
            })
            .with_session(scope.handle());
        let trigger = defer_trigger();
        let (_running, shutdown) = watch::channel(ShutdownPhase::Running);
        let fire = Fire {
            trigger: &trigger,
            runs: Runs::new(2).ok_or_eyre("a run needs a limit above 1")?,
            before: None,
            shutdown,
        };

        let fired = FireHandler::on_fire(&retry(self.handler.clone())?, context, fire).await;
        scope.end().await;
        Ok(fired)
    }
}

/// The output of [`PinStack`].
type PinOut = <PinStack as FallibleHandler>::Output;

/// The error of [`PinStack`].
type PinErr = <PinStack as FallibleHandler>::Error;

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
