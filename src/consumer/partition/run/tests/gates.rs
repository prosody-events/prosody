//! The timer defer layer splits a run of a key with deferred timers, and the
//! reload run of a fire of such a key then processes its head alone. The
//! monopolization layer splits a run of a key over its threshold. The dedup
//! fold stops a run whose end failed, and cuts a run at a size limit. The end
//! of a run waits for a merger, and its answers never wait for the group.

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use color_eyre::eyre::{OptionExt, Report, Result, bail, ensure, eyre};
use futures::future::join;
use itertools::iproduct;
use quanta::{Clock, with_clock};
use quickcheck::QuickCheck;
use serde_json::json;
use strum::VariantArray;
use tokio::runtime::Builder;
use tokio::sync::watch;
use tokio::time::{Instant, timeout};

use super::{Adapted, IndexCodec, Leaf, Script, Step, adapt, reader, run_records, script_run};
use crate::batch::tests::probe::{self, Log, Make, PLAIN, weight};
use crate::batch::{BatchSettings, batch, register};
use crate::consumer::DemandType;
use crate::consumer::message::ConsumerRecord;
use crate::consumer::middleware::FallibleHandler;
use crate::consumer::middleware::deduplication::{DeduplicationHandler, MemoryDeduplicationStore};
use crate::consumer::middleware::defer::config::DeferConfiguration;
use crate::consumer::middleware::defer::decider::AlwaysDefer;
use crate::consumer::middleware::defer::message::handler::MessageDeferHandler;
use crate::consumer::middleware::defer::message::store::MessageDeferStore;
use crate::consumer::middleware::defer::message::store::memory::MemoryMessageDeferStore;
use crate::consumer::middleware::defer::timer::TimerDeferHandler;
use crate::consumer::middleware::defer::timer::store::{MemoryTimerDeferStore, TimerDeferStore};
use crate::consumer::middleware::monopolization::MonopolizationError;
use crate::consumer::middleware::monopolization::tests::WindowedCase;
use crate::consumer::middleware::providers::LeafHandler;
use crate::consumer::middleware::respond::respond;
use crate::consumer::middleware::run::{
    Again, Cut, Fire, FireHandler, Fired, RunEnd, RunHandler, RunOutcome, SplitCause, Stop,
    StopCause,
};
use crate::consumer::middleware::tests::test_support::{
    MockEventContext, create_test_trigger_with, paused,
};
use crate::consumer::partition::{Runs, ShutdownPhase};
use crate::error::ErrorCategory;
use crate::loader::MemoryLoader;
use crate::otel::SpanRelation;
use crate::peer::router::loopback::TestRouter;
use crate::state::tests::support::UnavailableState;
use crate::telemetry::Telemetry;
use crate::test_util::TEST_RUNTIME;
use crate::test_util::assert_distinct_labels;
use crate::timers::TimerType;
use crate::{Key, Partition, Topic};

/// A run of a key with a deferred timer splits before any call. A run of a
/// key without one passes the gate to the dedup fold.
#[test]
fn timer_defer_splits_a_run_of_a_deferred_key() -> Result<()> {
    TEST_RUNTIME.block_on(async {
        let store = MemoryTimerDeferStore::new(SpanRelation::default());
        let (topic, partition) = ("test-topic".into(), Partition::from(0_i32));
        let handler = TimerDeferHandler {
            handler: fold(Script::one_key(&[Step::Count; 2], 2))?,
            store: store.clone(),
            decider: AlwaysDefer,
            config: DeferConfiguration::builder()
                .enabled(true)
                .base(Duration::from_secs(1))
                .max_delay(Duration::from_hours(1))
                .failure_threshold(0.9_f64)
                .build()
                .map_err(|error| eyre!("config error: {error}"))?,
            topic,
            partition,
            sender: Telemetry::new().partition_sender(topic, partition),
            source: Arc::from("test"),
        };

        let ran = Box::pin(handler.on_run(MockEventContext::new(), run_records(2).await?)).await;
        ensure!(
            !matches!(
                ran,
                RunOutcome::Split {
                    cause: SplitCause::Deferred,
                    ..
                }
            ),
            "a run of a key without deferred timers split at the gate"
        );
        let trigger = create_test_trigger_with("k0", 1000, TimerType::Application);
        store.defer_first_timer(&trigger).await?;
        let ran = Box::pin(handler.on_run(MockEventContext::new(), run_records(2).await?)).await;
        ensure!(
            matches!(
                &ran,
                RunOutcome::Split { cause: SplitCause::Deferred, results, .. } if results.is_empty()
            ),
            "a run of a key with a deferred timer did not split before its calls"
        );
        Ok(())
    })
}

/// A fire of a key with deferred messages and a deferred timer splits at the
/// timer defer gate, settles nothing, and processes its head alone. Without
/// the deferred timer, the fire passes the gate to the dedup fold. A run
/// whose retry timer write fails also settles nothing: it returns the result
/// of each call, and its head runs alone.
#[test]
fn timer_defer_splits_a_reload_run() -> Result<()> {
    paused(async {
        let timers = MemoryTimerDeferStore::new(SpanRelation::default());
        let (topic, partition) = (Topic::from("test-topic"), Partition::from(0_i32));
        let config = DeferConfiguration::builder()
            .enabled(true)
            .base(Duration::from_secs(1))
            .max_delay(Duration::from_hours(1))
            .failure_threshold(0.9_f64)
            .build()?;
        let sender = Telemetry::new().partition_sender(topic, partition);
        let gate = TimerDeferHandler {
            handler: fold(Script::one_key(&[Step::Pass; 2], 2))?,
            store: timers.clone(),
            decider: AlwaysDefer,
            config: config.clone(),
            topic,
            partition,
            sender: sender.clone(),
            source: Arc::from("test"),
        };
        let (key, loader) = (Key::from("k0"), MemoryLoader::new());
        let queue = MemoryMessageDeferStore::new();
        let handler = MessageDeferHandler {
            handler: gate,
            loader: loader.clone(),
            store: queue,
            decider: AlwaysDefer,
            config,
            topic,
            partition,
            sender,
            source: Arc::from("test"),
            dedup_version: Arc::from("1"),
        };
        for offset in 0..2 {
            loader.store_message(topic, partition, offset, key.clone(), json!({}));
        }
        handler.store.defer_first_message(&key, 0).await?;
        handler.store.defer_additional_message(&key, 1).await?;

        let trigger = create_test_trigger_with("k0", 1000, TimerType::DeferredMessage);
        let (_running, shutdown) = watch::channel(ShutdownPhase::Running);
        let alone = |fired: &Fired<_, _>| matches!(fired, Fired::Again(results, Again::Alone) if results.is_empty());
        let runs = Runs::new(2).ok_or_eyre("a reload run needs a limit above 1")?;
        let fire = || Fire {
            trigger: &trigger,
            runs,
            before: None,
            shutdown: shutdown.clone(),
        };
        let deferred = create_test_trigger_with("k0", 1000, TimerType::Application);
        timers.defer_first_timer(&deferred).await?;
        let fired = Box::pin(handler.on_fire(MockEventContext::new(), fire())).await;
        ensure!(
            alone(&fired),
            "a fire of a key with a deferred timer did not process its head alone"
        );

        timers.delete_key(&key).await?;
        let fired = Box::pin(handler.on_fire(MockEventContext::new(), fire())).await;
        ensure!(
            !alone(&fired),
            "a fire of a key without a deferred timer split at the gate"
        );

        let context = MockEventContext::new().with_timer_failures(1, ErrorCategory::Transient);
        let fired = Box::pin(handler.on_fire(context, fire())).await;
        ensure!(
            matches!(
                &fired,
                Fired::Again(results, Again::Alone) if results.iter().filter(|r| r.is_ok()).count() == 2
            ),
            "a run whose retry timer write failed did not return its two calls"
        );
        Ok(())
    })
}

/// The monopolization gate splits a run before any call exactly when the
/// run's key is over the threshold at the run's start. After the split, the
/// check refuses each message of the run alone.
#[test]
fn prop_monopolized_run_splits_at_its_start() {
    let property = |case: WindowedCase| monopolized_split(&case);
    QuickCheck::new().quickcheck(property as fn(WindowedCase) -> Result<()>);
}

/// Checks the gate over `case`. A mock clock stands at the case's check
/// instant, so the gate and the check of each message read the model's time.
fn monopolized_split(case: &WindowedCase) -> Result<()> {
    let (clock, mock) = Clock::mock();
    let reference = clock.now();
    mock.increment(case.elapsed());
    let monopolized = case.monopolized(0);
    with_clock(&clock, || {
        Builder::new_current_thread()
            .enable_all()
            .build()?
            .block_on(async {
                let inner = fold(Script::one_key(&[Step::Count; 2], 2))?;
                let handler = case.handler(inner, reference);
                let ran =
                    Box::pin(handler.on_run(MockEventContext::new(), run_records(2).await?)).await;
                match ran {
                    RunOutcome::Split {
                        run,
                        cause: SplitCause::Monopolized,
                        results,
                    } => {
                        ensure!(
                            monopolized && results.is_empty(),
                            "the gate split a run of a key under the threshold, or after a call"
                        );
                        for source in run.into_sources() {
                            let ConsumerRecord::Message(message) = source.record().clone() else {
                                bail!("a run of counting messages holds an excise");
                            };
                            let single = handler
                                .on_message(MockEventContext::new(), message, DemandType::Normal)
                                .await;
                            ensure!(
                                matches!(single, Err(MonopolizationError::Monopolization { .. })),
                                "the check let a message of a split run pass"
                            );
                        }
                    }
                    _ => ensure!(
                        !monopolized,
                        "the gate let a run of a key over the threshold pass"
                    ),
                }
                Ok(())
            })
    })
}

/// A failed end of a run splits the run, and a terminal failure abandons it.
/// Either way, each call of the run keeps its result. The end fails at the
/// write of the held timers.
#[test]
fn failed_end_stops_the_run() -> Result<()> {
    TEST_RUNTIME.block_on(async {
        let handler = fold(Script::one_key(&[Step::Timer; 2], 2))?;
        for category in [
            ErrorCategory::Permanent,
            ErrorCategory::Transient,
            ErrorCategory::Terminal,
        ] {
            let context = MockEventContext::new()
                .with_session(UnavailableState::new())
                .with_timer_failures(1, category);
            let terminal = category == ErrorCategory::Terminal;
            let stopped = match handler.on_run(context, run_records(2).await?).await {
                RunOutcome::Split {
                    cause: SplitCause::EndFailed,
                    results,
                    ..
                } => !terminal && results.len() == 2,
                RunOutcome::Abandoned { results, .. } => terminal && results.len() == 2,
                _ => false,
            };
            ensure!(
                stopped,
                "the end failed {category:?}, and the fold stopped the run wrongly"
            );
        }
        Ok(())
    })
}

/// The dedup fold cuts a run after the first call that leaves its object at
/// a limit, and names the cut. A run in which no call reaches a limit runs
/// every call that its source gives. A `max_messages` counts the calls of the
/// run. With both limits, the first limit that a call reaches cuts the run.
/// A source that gives fewer calls than records, as after a failed earlier
/// attempt, ends the run with the label `failed`, unless a limit cut it
/// first.
#[test]
fn prop_run_cuts_at_the_limit() -> Result<()> {
    let limits = || (0..7).map(NonZeroUsize::new);
    let runs = (2..7).flat_map(|messages| (2..=messages).map(move |calls| (messages, calls)));
    for ((messages, calls), max_size, max_messages) in iproduct!(runs, limits(), limits()) {
        TEST_RUNTIME.block_on(check_cut(messages, calls, max_size, max_messages))?;
    }
    Ok(())
}

/// Runs `messages` messages of one key that each hold their index in an
/// object with `max_size` and `max_messages`, from a source that gives at
/// most `calls` of them, and checks where the fold cut the run.
async fn check_cut(
    messages: usize,
    calls: usize,
    max_size: Option<NonZeroUsize>,
    max_messages: Option<NonZeroUsize>,
) -> Result<()> {
    let batch = probe::Script {
        max_size,
        max_messages,
        ..PLAIN
    };
    let script = Script {
        batch: Some(batch),
        ..Script::one_key(&vec![Step::Pass; messages], messages)
    };
    let records = Script::one_key(&vec![Step::Count; messages], messages);
    let context = MockEventContext::new().with_session(UnavailableState::new());
    let ran = fold(script)?
        .on_run(context, script_run(&records, calls).await?)
        .await;
    let RunOutcome::Ended { run, outputs, stop } = ran else {
        bail!("a run of {messages} did not end");
    };
    ensure!(
        !matches!(stop, Some(Stop::Failed(..))),
        "a run of passing calls discarded a call"
    );
    let (many, remaining) = run.settle(outputs, stop);

    let at = |limit: Option<NonZeroUsize>, load: usize| limit.is_some_and(|l| load >= l.get());
    let reached = |ran: usize| at(max_size, (0..ran).map(weight).sum()) || at(max_messages, ran);
    let first = (1..=calls).find(|&ran| reached(ran));
    let (ran, model) = (many.calls(), first.unwrap_or(calls));
    ensure!(ran == model, "the run ran {ran} calls, model {model}");
    let cut = remaining.map(|remaining| remaining.cause.label());
    let model = (model < messages).then(|| match first {
        Some(_) => Cut::Limit.into(),
        None => "failed",
    });
    ensure!(cut == model, "the run cut {cut:?}, model {model:?}");
    Ok(())
}

/// The end of a run waits for the merger of its object, so a run with no other
/// key waits the `max_wait`. A request at any place in the run still gets its
/// answer before the `max_wait` ends, so an answer never waits for the group.
#[test]
fn an_answer_never_waits_for_the_group() -> Result<()> {
    const MAX_WAIT: Duration = Duration::from_millis(100);
    paused(async {
        for request in 0..3 {
            let mut steps = [Step::Pass; 3];
            steps[request] = Step::Request;
            let script = Script {
                batch: Some(PLAIN),
                ..Script::one_key(&steps, 3)
            };
            let definition = batch(Make::new(0, PLAIN, &Log::default())).max_wait(MAX_WAIT);
            let settings = BatchSettings {
                capacity: 2,
                ..BatchSettings::without_groups(1)
            };
            let (handle, tables, mergers) = register(definition, settings)?;
            let leaf = Leaf::new(Arc::new(script.clone()), None).holding(handle);
            let leaf = LeafHandler::with_tables(leaf, tables, (), settings.flush_budget);
            let (router, mut deliveries) = TestRouter::new()?;
            let handler = DeduplicationHandler {
                inner: respond::<IndexCodec, _, _, _, _>(leaf, router, reader()?),
                store: MemoryDeduplicationStore::new(),
            };
            let context = MockEventContext::new().with_session(UnavailableState::new());
            let begun = Instant::now();
            let answered = async {
                let answer = timeout(MAX_WAIT * 10, deliveries.recv()).await?;
                Ok::<_, Report>(answer.map(|_| begun.elapsed()))
            };
            let run = handler.on_run(context, script_run(&script, 3).await?);
            let (ran, answered) = join(run, answered).await;
            let answered = answered?;
            let took = begun.elapsed();
            mergers.close().await;
            ensure!(
                matches!(ran, RunOutcome::Ended { stop: None, .. }),
                "the run with a request at {request} did not end"
            );
            ensure!(
                took >= MAX_WAIT,
                "the run took {took:?} and joined no group"
            );
            ensure!(
                answered.is_some_and(|answered| answered < MAX_WAIT),
                "the request at {request} got its answer at {answered:?}"
            );
        }
        Ok(())
    })
}

/// The dedup fold over a leaf of `script`.
fn fold(script: Script) -> Result<DeduplicationHandler<Adapted, MemoryDeduplicationStore>> {
    Ok(DeduplicationHandler {
        inner: adapt(Leaf::new(Arc::new(script), None))?,
        store: MemoryDeduplicationStore::new(),
    })
}

/// Each end of a run has its own `end` label on the run length metric, so an
/// operator can tell a cut, which settles the calls before it, from a split.
#[test]
fn each_run_end_has_its_own_label() -> Result<()> {
    let cuts = Cut::VARIANTS
        .iter()
        .map(|&cut| RunEnd::Stopped(StopCause::Cut(cut)));
    let splits = SplitCause::VARIANTS
        .iter()
        .map(|&cause| RunEnd::Split(cause));
    let stops = [StopCause::Failed, StopCause::Discarded].map(RunEnd::Stopped);
    let ends = [RunEnd::Complete, RunEnd::Rerun, RunEnd::Abandoned];
    let all = cuts.chain(splits).chain(stops).chain(ends);
    assert_distinct_labels(all.map(RunEnd::label))
}
