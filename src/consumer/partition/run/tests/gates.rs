//! The timer defer layer splits a run of a key with deferred timers.

use std::sync::Arc;
use std::time::Duration;

use color_eyre::eyre::{Result, ensure, eyre};

use super::{Leaf, Script, Step, run_messages};
use crate::Partition;
use crate::consumer::middleware::deduplication::{DeduplicationHandler, MemoryDeduplicationStore};
use crate::consumer::middleware::defer::config::DeferConfiguration;
use crate::consumer::middleware::defer::decider::AlwaysDefer;
use crate::consumer::middleware::defer::timer::TimerDeferHandler;
use crate::consumer::middleware::defer::timer::store::{MemoryTimerDeferStore, TimerDeferStore};
use crate::consumer::middleware::providers::LeafHandler;
use crate::consumer::middleware::run::{Ran, RunHandler, SplitCause};
use crate::consumer::middleware::tests::test_support::{
    MockEventContext, create_test_trigger_with,
};
use crate::otel::SpanRelation;
use crate::telemetry::Telemetry;
use crate::test_util::TEST_RUNTIME;
use crate::timers::TimerType;

/// A run of a key with a deferred timer splits before any call. A run of a
/// key without one passes the gate to the dedup fold.
#[test]
fn timer_defer_splits_a_run_of_a_deferred_key() -> Result<()> {
    TEST_RUNTIME.block_on(async {
        let script = Script {
            messages: vec![(0, Step::Count); 2],
            limit: 2,
            heals: 0,
        };
        let calls = run_messages(2).await?;

        let store = MemoryTimerDeferStore::new(SpanRelation::default());
        let (topic, partition) = ("test-topic".into(), Partition::from(0_i32));
        let handler = TimerDeferHandler {
            handler: DeduplicationHandler {
                inner: LeafHandler::new(Leaf::new(Arc::new(script), None)),
                store: MemoryDeduplicationStore::new(),
            },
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

        let ran = handler.on_run(MockEventContext::new(), &calls).await;
        ensure!(
            !matches!(ran, Ran::Split(SplitCause::Deferred, _)),
            "a run of a key without deferred timers split at the gate"
        );
        let trigger = create_test_trigger_with("k0", 1000, TimerType::Application);
        store.defer_first_timer(&trigger).await?;
        let ran = handler.on_run(MockEventContext::new(), &calls).await;
        ensure!(
            matches!(&ran, Ran::Split(SplitCause::Deferred, calls) if calls.is_empty()),
            "a run of a key with a deferred timer did not split before its calls"
        );
        Ok(())
    })
}
