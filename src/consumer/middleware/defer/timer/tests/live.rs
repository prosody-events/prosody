//! A deferred timer whose retry fails with a terminal error waits for the
//! next assignment of its partition.

use super::*;
use crate::consumer::EventHandler;
use crate::consumer::event_context::PartitionEventContext;
use crate::consumer::middleware::tests::test_support::faults::retry;
use crate::consumer::middleware::tests::test_support::{ScriptedHandler, paused};
use crate::consumer::partition::ShutdownPhase;
use crate::timers::store::memory::memory_store;
use crate::timers::test_support::{own_past_slabs, setup_timer_manager_with_store, test_segment};
use color_eyre::eyre::{Result, ensure};
use futures::StreamExt;
use serde_json::Value;
use std::pin::pin;
use tokio::sync::watch;
use tokio::time::timeout;

/// Each assignment runs the retry once. The queue keeps the entry, and the
/// store keeps the retry timer that fired.
#[test]
fn a_terminal_retry_runs_once_for_each_assignment() -> Result<()> {
    paused(async {
        let store = memory_store(test_segment("live", 300_u32));
        let past = own_past_slabs(&store).await?;
        let key = Key::from("key");
        let queue = MemoryTimerDeferStore::default();
        let queued = Trigger::for_testing(key.clone(), past, TimerType::Application);
        queue.defer_first_timer(&queued).await?;
        let inner = ScriptedHandler::always_failing(ErrorCategory::Terminal);
        let handler = defer_handler(inner.clone(), queue.clone(), Topic::from("topic"), 0)?;
        let handler = retry(handler)?;
        let telemetry = Telemetry::new();

        for assignment in 1..=3 {
            let (stream, manager, shutdown) =
                setup_timer_manager_with_store(store.clone(), ShutdownPhase::default(), &telemetry)
                    .await?;
            let mut stream = pin!(stream);
            if assignment == 1 {
                let trigger = Trigger::for_testing(key.clone(), past, TimerType::DeferredTimer);
                manager.schedule_trigger(trigger).await?;
            }

            // The longest backoff is one hour. A second run ends the wait.
            while inner.call_count() <= assignment
                && let Ok(Some(pending)) = timeout(Duration::from_hours(2), stream.next()).await
            {
                let Some(timer) = pending.fire().await else {
                    continue;
                };
                let context = PartitionEventContext::new(
                    key.clone(),
                    shutdown.subscribe(),
                    watch::channel(false),
                    manager.clone(),
                    UnavailableState::<Value>::new(),
                );
                EventHandler::on_timer(&handler, context, timer, DemandType::Normal).await;
            }

            let calls = inner.call_count();
            ensure!(
                calls == assignment,
                "the handler ran {calls} times in {assignment} assignments"
            );
            let retries = manager
                .scheduled_times(&key, TimerType::DeferredTimer)
                .await?;
            ensure!(
                retries == [past],
                "the retry timers are {retries:?}, not {past:?}"
            );
            let entries = queue.deferred_times(&key).await?;
            ensure!(
                entries == [past],
                "the queue holds {entries:?}, not {past:?}"
            );
            shutdown.advance(ShutdownPhase::Cancelling);
        }
        Ok(())
    })
}
