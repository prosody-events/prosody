//! A failed step of a fire of a deferred key's retry timer keeps the trigger.
//! The fire holds the only trigger that covers the queue, so a failed timer
//! write or queue step never settles it.

use super::*;
use crate::batch::AttemptError;
use crate::consumer::middleware::deduplication::DeduplicationError;
use crate::consumer::middleware::defer::message::handler::fire::mark_fired;
use crate::consumer::middleware::defer::message::handler::tests::store::StoreOp;
use crate::consumer::middleware::run::{Again, Fire, FireHandler, Fired, abandons};
use crate::consumer::middleware::tests::test_support::faults::FailableStoreError;
use crate::consumer::middleware::tests::test_support::faults::{FaultKind, retry};
use crate::consumer::partition::{Runs, ShutdownPhase};
use color_eyre::eyre::OptionExt;
use tokio::sync::watch;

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

/// Fires the retry trigger of the key once as a single reload, through
/// the real outer retry and settle, on a context that `fault` prepares.
async fn fire_alone(fx: &Fixture, fault: Option<WriteFault>) -> Result<Left> {
    let (session, _cells, _dirty, recorded) = fx.session(timer_event())?;
    let scope = EventStateScope::new(session);
    let timers = fault.map_or_else(MockEventContext::new, |fault| {
        fault.inject(MockEventContext::new())
    });
    let context = timers.clone().with_session(scope.handle());
    let (timer, commits, aborts) = RecordingTimer::new(defer_trigger());

    EventHandler::on_timer(
        &retry(fx.handler.clone())?,
        context,
        timer,
        DemandType::Normal,
    )
    .await;
    scope.end().await;

    let key = Key::from(KEY);
    Ok(Left {
        head: fx.defer_store.get_next_deferred_message(&key).await?,
        processed: fx.leaf.processed(),
        recorded: recorded.lock().clone(),
        replacements: timers.durable_scheduled(TimerType::DeferredMessage).len(),
        commits: commits.load(Ordering::SeqCst),
        aborts: aborts.load(Ordering::SeqCst),
    })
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

        let left = fire_alone(&fx, Some(fault)).await?;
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
        assert_eq!(fire_alone(&fx, None).await?, completed, "{fault:?} restart");
    }
    Ok(())
}

/// Where a step of a reload run fails.
#[derive(Clone, Copy, Debug)]
enum Site {
    /// The read of the queue head.
    HeadRead,
    /// The removal of the key of an empty queue.
    Orphan,
    /// The retry timer of a head whose message cannot load.
    Load,
    /// The retry timer of a head whose call failed.
    HeadFailure,
    /// The retry timer after the calls of the run.
    Calls,
}

impl Site {
    const ALL: [Self; 5] = [
        Self::HeadRead,
        Self::Orphan,
        Self::Load,
        Self::HeadFailure,
        Self::Calls,
    ];

    /// A fixture whose step at this site fails with `fault`, and the context
    /// of the attempt.
    async fn arm(self, fault: WriteFault) -> Result<(Fixture, MockEventContext)> {
        let store = |fx: &Fixture, op| {
            let kind = match fault.category {
                ErrorCategory::Transient => FaultKind::Transient,
                ErrorCategory::Permanent => FaultKind::Permanent,
                ErrorCategory::Terminal => FaultKind::Terminal,
            };
            fx.defer_store.next_fault.set(Some((op, kind)));
        };
        let timers = fault.inject(MockEventContext::new());
        Ok(match self {
            Self::HeadRead => {
                let fx = queued([0, 1]).await?;
                store(&fx, StoreOp::GetNext);
                (fx, MockEventContext::new())
            }
            Self::Orphan => {
                let fx = Fixture::new()?;
                store(&fx, StoreOp::DeleteKey);
                (fx, MockEventContext::new())
            }
            Self::Load => {
                let fx = Fixture::new()?;
                let key = Key::from(KEY);
                fx.seed_message(1);
                fx.defer_store.defer_first_message(&key, 0).await?;
                fx.defer_store.defer_additional_message(&key, 1).await?;
                (fx, timers)
            }
            Self::HeadFailure => {
                let fx = queued([0, 1]).await?;
                fx.leaf.fail_next(ErrorCategory::Transient);
                (fx, timers)
            }
            Self::Calls => (queued([0, 1]).await?, timers),
        })
    }

    /// Whether the step at this site is a store step, which ignores whether
    /// the write applied.
    fn stores(self) -> bool {
        matches!(self, Self::HeadRead | Self::Orphan)
    }

    /// The queue head that the failed step keeps, and the offsets that the
    /// leaf processed before it.
    fn kept(self) -> (Option<(Offset, u32)>, Vec<Offset>) {
        match self {
            Self::HeadRead | Self::Load => (Some((0, 0)), Vec::new()),
            Self::Orphan => (None, Vec::new()),
            Self::HeadFailure => (Some((0, 0)), vec![0]),
            Self::Calls => (Some((0, 0)), vec![0, 1]),
        }
    }
}

/// A failed step of a reload run never settles the fire. A transient failure
/// runs the head alone, under the retry policy. Any other failure abandons
/// the attempt with a terminal error, whether a write applied or not. The
/// queue keeps its head, and a restart with no new live message settles.
#[tokio::test(start_paused = true)]
async fn failed_run_step_keeps_the_trigger() -> Result<()> {
    for site in Site::ALL {
        for fault in WriteFault::all().filter(|fault| !(site.stores() && fault.applied)) {
            let (fx, context) = site.arm(fault).await?;
            let fired = fire_run(&fx, context).await?;
            let kept = match fired {
                Fired::Again(_, Again::Alone) => !fault.abandons(),
                Fired::Abandoned(results) => fault.abandons() && results.iter().any(abandons),
                Fired::Settle(_) | Fired::Again(..) => false,
            };
            assert!(
                kept,
                "{site:?}, {fault:?}: the answer does not keep the trigger"
            );
            let (head, processed) = site.kept();
            let key = Key::from(KEY);
            let left = fx.defer_store.get_next_deferred_message(&key).await?;
            assert_eq!(left, head, "{site:?}, {fault:?}");
            assert_eq!(fx.leaf.processed(), processed, "{site:?}, {fault:?}");

            let restart = fire_run(&fx, MockEventContext::new()).await?;
            assert!(
                matches!(restart, Fired::Settle(Ok(_))),
                "{site:?}, {fault:?}: the restart settles",
            );
        }
    }
    Ok(())
}

/// One run attempt of up to two messages for a fire of the retry trigger of
/// the key, on `context`. It calls `on_fire` of the real outer retry, which
/// forwards to the defer layer, and returns the answer. The partition
/// dispatch acts on that answer, so this attempt neither settles nor aborts
/// the trigger.
async fn fire_run(fx: &Fixture, context: MockEventContext) -> Result<Fired<PinOut, PinErr>> {
    let (session, ..) = fx.session(timer_event())?;
    let scope = EventStateScope::new(session);
    let context = context.with_session(scope.handle());
    let trigger = defer_trigger();
    let (_running, shutdown) = watch::channel(ShutdownPhase::Running);
    let fire = Fire {
        trigger: &trigger,
        runs: Runs::new(2).ok_or_eyre("a run needs a limit above 1")?,
        before: None,
        shutdown,
    };

    let fired = FireHandler::on_fire(&retry(fx.handler.clone())?, context, fire).await;
    scope.end().await;
    Ok(fired)
}

/// The output of [`PinStack`].
type PinOut = <PinStack as FallibleHandler>::Output;

/// The error of [`PinStack`].
type PinErr = <PinStack as FallibleHandler>::Error;

/// The exit of a run attempt marks a failed step of the layer in each kind
/// of answer, and keeps a handler error as it is.
#[test]
fn the_answer_marks_each_failed_step() {
    let step = || Err(DeferError::Store(FailableStoreError::Transient));
    let error = || AttemptError::Handler(StagingError(ErrorCategory::Transient));
    let handler = || Err(DeferError::Handler(DeduplicationError::Inner(error())));
    let cases: [(&str, Fired<PinOut, PinErr>, &[bool]); 3] = [
        ("Settle", Fired::Settle(step()), &[true]),
        (
            "Again",
            Fired::Again(vec![handler(), step()], Again::Alone),
            &[false, true],
        ),
        (
            "Abandoned",
            Fired::Abandoned(vec![handler(), step()]),
            &[false, true],
        ),
    ];
    for (name, answer, expected) in cases {
        let results = match mark_fired::<PinInner, PinDeferStore, MemoryLoader<Value>>(answer) {
            Fired::Settle(result) => vec![result],
            Fired::Again(results, _) | Fired::Abandoned(results) => results,
        };
        let marked: Vec<_> = results
            .iter()
            .map(|result| matches!(result, Err(DeferError::Fire(_))))
            .collect();
        assert_eq!(marked, expected, "{name}");
    }
}

/// The inner handler of [`PinStack`].
type PinInner = DeduplicationHandler<LeafHandler<StagingLeaf>, MemoryDeduplicationStore>;

/// The defer store of [`PinStack`].
type PinDeferStore = FailableStore<MemoryMessageDeferStore>;
