//! The timer defer layer splits a run of a key with deferred timers. The
//! dedup fold stops a run whose end failed, and cuts a run at a size limit.

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use color_eyre::eyre::{Result, bail, ensure, eyre};
use quickcheck::QuickCheck;

use super::{Adapted, Leaf, Script, Step, adapt, run_messages};
use crate::Partition;
use crate::batch::tests::probe::{self, PLAIN, weight};
use crate::consumer::middleware::deduplication::{DeduplicationHandler, MemoryDeduplicationStore};
use crate::consumer::middleware::defer::config::DeferConfiguration;
use crate::consumer::middleware::defer::decider::AlwaysDefer;
use crate::consumer::middleware::defer::timer::TimerDeferHandler;
use crate::consumer::middleware::defer::timer::store::{MemoryTimerDeferStore, TimerDeferStore};
use crate::consumer::middleware::run::{Cut, Ran, RunHandler, SplitCause};
use crate::consumer::middleware::tests::test_support::{
    MockEventContext, create_test_trigger_with,
};
use crate::error::ErrorCategory;
use crate::otel::SpanRelation;
use crate::state::tests::support::UnavailableState;
use crate::telemetry::Telemetry;
use crate::test_util::TEST_RUNTIME;
use crate::timers::TimerType;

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

        let ran = handler
            .on_run(MockEventContext::new(), run_messages(2).await?)
            .await;
        ensure!(
            !matches!(ran, Ran::Split(SplitCause::Deferred, ..)),
            "a run of a key without deferred timers split at the gate"
        );
        let trigger = create_test_trigger_with("k0", 1000, TimerType::Application);
        store.defer_first_timer(&trigger).await?;
        let ran = handler
            .on_run(MockEventContext::new(), run_messages(2).await?)
            .await;
        ensure!(
            matches!(&ran, Ran::Split(SplitCause::Deferred, _, calls) if calls.is_empty()),
            "a run of a key with a deferred timer did not split before its calls"
        );
        Ok(())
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
            let stopped = match handler.on_run(context, run_messages(2).await?).await {
                Ran::Split(SplitCause::Phase, _, calls) => !terminal && calls.len() == 2,
                Ran::Abandoned(_, calls) => terminal && calls.len() == 2,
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
/// the limit, and names the cut. A run in which no call reaches the limit
/// runs every call. An object without its own size counts the calls of the
/// run.
#[test]
fn prop_run_cuts_at_the_limit() {
    fn property(messages: u8, limit: u8, sized: bool) -> Result<bool> {
        let messages = usize::from(messages % 5) + 2;
        let limit = NonZeroUsize::MIN.saturating_add(usize::from(limit % 6));
        TEST_RUNTIME.block_on(check_cut(messages, limit, sized))?;
        Ok(true)
    }
    QuickCheck::new().quickcheck(property as fn(u8, u8, bool) -> Result<bool>);
}

/// Runs `messages` messages of one key that each hold their index in an
/// object with `limit`, and checks where the fold cut the run.
async fn check_cut(messages: usize, limit: NonZeroUsize, sized: bool) -> Result<()> {
    let batch = probe::Script {
        limit: Some(limit),
        sized,
        ..PLAIN
    };
    let script = Script {
        batch: Some(batch),
        ..Script::one_key(&vec![Step::Pass; messages], messages)
    };
    let context = MockEventContext::new().with_session(UnavailableState::new());
    let ran = fold(script)?
        .on_run(context, run_messages(messages).await?)
        .await;
    let Ran::Ended(many, cut) = ran else {
        bail!("a run of {messages} did not end");
    };

    let size = |ran: usize| {
        if sized {
            (0..ran).map(weight).sum()
        } else {
            ran
        }
    };
    let first = (1..=messages).find(|&ran| size(ran) >= limit.get());
    let (calls, model) = (1 + many.rest.len(), first.unwrap_or(messages));
    ensure!(calls == model, "the run ran {calls} calls, model {model}");
    let cut = cut.map(|(cut, _)| cut);
    let model = first.filter(|&calls| calls < messages).map(|_| Cut::Limit);
    ensure!(cut == model, "the run cut {cut:?}, model {model:?}");
    Ok(())
}

/// The dedup fold over a leaf of `script`.
fn fold(script: Script) -> Result<DeduplicationHandler<Adapted, MemoryDeduplicationStore>> {
    Ok(DeduplicationHandler {
        inner: adapt(Leaf::new(Arc::new(script), None))?,
        store: MemoryDeduplicationStore::new(),
    })
}
