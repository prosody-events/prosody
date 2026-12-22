//! V6 could leave a future timer at the head after a prior delivery.

use super::{OutcomeHandler, defer_handler};
use crate::Key;
use crate::consumer::event_context::{EventContext, PartitionEventContext};
use crate::consumer::middleware::defer::timer::store::TimerDeferStore;
use crate::consumer::middleware::defer::timer::store::memory::MemoryTimerDeferStore;
use crate::consumer::middleware::tests::test_support::faults::retry;
use crate::consumer::middleware::tests::test_support::recording_session;
use crate::consumer::partition::ShutdownPhase;
use crate::consumer::{DemandType, EventHandler};
use crate::otel::SpanRelation;
use crate::state::manager::EventStateScope;
use crate::state::registry::CollectionDefRegistry;
use crate::state::session::sealed::StateLifecycle;
use crate::state::{EventRef, StateKey, TimerEventRef};
use crate::telemetry::Telemetry;
use crate::test_util::{init_global_test_tracing, sampled_remote_context};
use crate::timers::datetime::CompactDateTime;
use crate::timers::store::memory::memory_store;
use crate::timers::store::{SegmentVersion, TriggerStore};
use crate::timers::test_support::{own_past_slabs, setup_timer_manager_with_store, test_segment};
use crate::timers::{TimerType, Trigger};
use color_eyre::eyre::{OptionExt, Result};
use futures::{StreamExt, pin_mut};
use opentelemetry::trace::TraceContextExt;
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::timeout;

#[tokio::test(start_paused = true)]
async fn a_future_queue_head_moves_only_the_retry() -> Result<()> {
    init_global_test_tracing()?;
    for cancel in [false, true] {
        let key = Key::from("future");
        let queue = MemoryTimerDeferStore::new(SpanRelation::Child);
        let due = CompactDateTime::now()?.add_duration(3600_u32.into())?;
        let trace = sampled_remote_context();
        let original =
            Trigger::restored(key.clone(), due, TimerType::Application, -3, trace.clone());
        queue.defer_first_timer(&original).await?;
        queue.set_retry_count(&key, 3).await?;

        let mut segment = test_segment("future-head", 300_u32);
        segment.version = SegmentVersion::V6;
        let id = segment.id;
        let store = memory_store(segment).with_queue(queue.clone());
        let past = own_past_slabs(&store).await?;
        let (stream, manager, shutdown) =
            setup_timer_manager_with_store(store, ShutdownPhase::default(), &Telemetry::new())
                .await?;
        pin_mut!(stream);
        let slot = manager.replace_retry(&key, None, past, None).await?;
        let pending = timeout(Duration::from_secs(10), stream.next())
            .await?
            .ok_or_eyre("the scheduler stopped")?;
        let mut firing = pending.fire().await.ok_or_eyre("the retry was inactive")?;
        let fired = firing.trigger();
        let event = TimerEventRef::new(fired.timer_type, fired.time, fired.tag);
        assert_eq!((fired.time, fired.tag), (past, slot.trigger.tag));
        firing.set_retry(slot);

        let (session, ..) = recording_session(
            CollectionDefRegistry::default(),
            StateKey::new(id, key.clone()),
            EventRef::Timer(event),
        );
        let scope = EventStateScope::new(session);
        let context = PartitionEventContext::new(
            key.clone(),
            shutdown.subscribe(),
            watch::channel(false),
            manager.clone(),
            scope.handle(),
        );
        if cancel {
            context.cancel();
        }
        let probe = OutcomeHandler::new();
        let handler = defer_handler(probe.clone(), queue.clone(), "test".into(), 0)?;
        let handler = retry(handler)?;
        EventHandler::on_timer(&handler, context, firing, DemandType::Normal).await;
        assert!(probe.timer_calls().is_empty(), "a future timer ran early");
        assert_eq!(scope.handle().recovery_owns(), cancel, "wrong retry owner");
        scope.end().await;

        let current = manager.retry_slot(&key).await?.ok_or_eyre("lost retry")?;
        if cancel {
            assert_eq!(
                (current.trigger.time, current.trigger.tag),
                (past, event.tag)
            );
        } else {
            assert_eq!(current.trigger.time, due);
            assert_eq!(
                manager
                    .scheduled_times(&key, TimerType::DeferredTimer)
                    .await?,
                [due]
            );
        }
        let row = queue
            .get_next_deferred_timer(&key)
            .await?
            .ok_or_eyre("lost future timer")?;
        assert_eq!(
            (row.trigger.time, row.trigger.tag, row.retry_count),
            (due, original.tag, 3)
        );
        assert_eq!(
            row.trigger.context().span().span_context().trace_id(),
            trace.span().span_context().trace_id()
        );
    }
    Ok(())
}
