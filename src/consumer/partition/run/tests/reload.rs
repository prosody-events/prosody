//! A retry timer flushes one ordered prefix and leaves the suffix reachable.

use super::*;
use crate::batch::tests::probe::{Entry, Script as Batch};
use crate::consumer::middleware::defer::decider::AlwaysDefer;
use crate::consumer::middleware::defer::message::MessageDeferHandler;
use crate::consumer::middleware::defer::message::store::{
    MemoryMessageDeferStore, MessageDeferStore,
};
use crate::consumer::middleware::run::ReloadRun;
use crate::consumer::middleware::tests::test_support::{
    FlakyMarkerDedup, MockEventContext, RecordingTimer, create_test_trigger_with,
};
use crate::consumer::partition::dispatch::process_reload;
use crate::state::dirty::DirtyStore;
use crate::state::tests::support::session_over;
use crate::state::{EventRef, TimerEventRef};
use crate::telemetry::Telemetry;
use crate::timers::TimerRequest;
use crate::timers::store::memory::memory_store;
use crate::timers::test_support::{own_past_slabs, setup_timer_manager_with_store, test_segment};
use color_eyre::eyre::OptionExt;
use futures::StreamExt;
use std::iter::once;
use std::pin::pin;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::timeout;
use tracing::Span;

#[test]
fn deferred_run_flushes_only_the_available_prefix() -> Result<()> {
    for (capacity, limit) in [(3, 3), (3, 2), (2, 3), (1, 3)] {
        paused(prefix(capacity, limit, Some(PLAIN), false))?;
    }
    for batch in [None, Some(PLAIN)] {
        paused(prefix(3, 3, batch, true))?;
    }
    Ok(())
}

async fn prefix(
    capacity: usize,
    limit: usize,
    batch: Option<Batch>,
    fail_last: bool,
) -> Result<()> {
    let key = Key::from("k0");
    let offsets = [7, 19, 42];
    let (loader, queue) = seed(&key, capacity).await?;
    let mut script = Script {
        batch,
        ..Script::one_key(&[Step::Count; 43], limit)
    };
    script.messages[7].1 = Step::Heals(2);
    if fail_last {
        script.messages[42].1 = Step::Heals(2);
    }
    let leaf = Leaf::new(Arc::new(script), None);
    let log = Log::default();

    let manager = test_manager(
        MemoryCellStore::new(MemoryCells::new()),
        leaf.dedup.clone(),
        registry()?,
        Uuid::new_v4(),
        (),
        loader.clone(),
    );
    let handler = stack_for_queue(&leaf, &log, loader, queue.clone())?;
    let store = memory_store(test_segment("reload", 300_u32));
    let past = own_past_slabs(&store).await?;
    let (stream, timers, assignment) =
        setup_timer_manager_with_store(store, ShutdownPhase::default(), &Telemetry::new()).await?;
    let mut stream = pin!(stream);
    let services = Services {
        timer_manager: &timers,
        state_manager: &manager,
        assignment: &assignment,
    };
    let mut count = 0;
    let retry = TimerType::DeferredMessage;
    let width = if fail_last { 2 } else { capacity.min(limit) };
    let empty = &offsets[..0];
    for chunk in once(empty).chain(offsets.chunks(width)).chain(once(empty)) {
        if count == offsets.len() {
            // A crash left the last entry in the queue after its ID committed.
            queue.defer_first_message(&key, 42).await?;
        }
        // CompactDateTime uses wall time. Move the retry into an owned slab.
        let request = TimerRequest::new(key.clone(), past, retry, Span::current());
        timers.clear_and_schedule(request).await?;
        let timer = loop {
            let pending = timeout(Duration::from_secs(60), stream.next())
                .await?
                .ok_or_eyre("no retry timer")?;
            if pending.trigger().time == past {
                break pending;
            }
            assert!(pending.fire().await.is_none());
        };
        let process = process_reload(timer, &handler, services, SpanRelation::default(), limit);
        Box::pin(process).await;
        count += chunk.len();
        let scheduled = timers.scheduled_times(&key, retry).await?;
        assert_eq!(scheduled.len(), usize::from(count < offsets.len()));
        if count == 0 {
            assert_eq!(leaf.reads.lock().len(), 1);
        }
        let expected = [7, 19, 42];
        assert_eq!(*leaf.commits.lock(), expected[..count]);
        assert_eq!(leaf.dedup.recorded().lock().len(), count);
        let head = offsets.get(count).map(|&offset| {
            let failed = count == 0 || fail_last && offset == 42;
            (offset, u32::from(failed))
        });
        assert_eq!(queue.get_next_deferred_message(&key).await?, head);
    }
    assignment.advance(ShutdownPhase::Cancelling);

    let flushes: Vec<_> = log
        .entries()
        .into_iter()
        .filter(Entry::ok_flush)
        .map(|entry| entry.records)
        .collect();
    if batch.is_some() {
        assert_eq!(flushes, [7, 19, 42].chunks(width).collect::<Vec<_>>());
    } else {
        assert_eq!(flushes.len(), 0);
    }
    Ok(())
}

async fn seed(
    key: &Key,
    capacity: usize,
) -> Result<(MemoryLoader<Value>, MemoryMessageDeferStore)> {
    let (topic, partition) = (IDENTITY.topic.into(), IDENTITY.partition);
    let loader = MemoryLoader::with_capacity(capacity);
    let queue = MemoryMessageDeferStore::new();
    queue.defer_first_message(key, 7).await?;
    for offset in [7, 19, 42] {
        loader.store_message(topic, partition, offset, key.clone(), Value::Null);
        if offset != 7 {
            queue.defer_additional_message(key, offset).await?;
        }
    }
    Ok((loader, queue))
}

fn stack_for_queue(
    leaf: &Leaf,
    log: &Log,
    loader: MemoryLoader<Value>,
    queue: MemoryMessageDeferStore,
) -> Result<impl RunHandler<Payload = Value> + EventHandler<Payload = Value>> {
    let inner = adapt_with_log(leaf.clone(), log)?;
    let (topic, partition) = (IDENTITY.topic.into(), IDENTITY.partition);
    retry(MessageDeferHandler {
        handler: DeduplicationHandler {
            inner,
            store: leaf.dedup.clone(),
        },
        loader,
        store: queue,
        decider: AlwaysDefer,
        config: defer_config()?,
        topic,
        partition,
        sender: Telemetry::new().partition_sender(topic, partition),
        source: Arc::from(IDENTITY.group_id),
        dedup_version: Arc::from(IDENTITY.version),
    })
}

#[test]
fn rejected_replacement_keeps_the_original_timer() -> Result<()> {
    use ErrorCategory::{Permanent, Transient};
    for (category, stop) in [(Permanent, false), (Transient, false), (Transient, true)] {
        paused(async {
            let trigger = create_test_trigger_with("k0", 1, TimerType::DeferredMessage);
            let key = trigger.key.clone();
            let fired = TimerEventRef::new(trigger.timer_type, trigger.time, trigger.tag);
            let (timer, committed, aborted) = RecordingTimer::new(trigger);
            let partition = MockEventContext::new();
            let dedup = FlakyMarkerDedup::new(usize::from(stop), category)
                .with_stop(Some(partition.sibling()));
            let (loader, queue) = seed(&key, 3).await?;
            let session = session_over(
                MemoryCellStore::new(MemoryCells::new()),
                dedup.clone(),
                loader.clone(),
                &Arc::default(),
                StateKey::new(Uuid::new_v4(), key.clone()),
                EventRef::Timer(fired),
                Arc::new(DirtyStore::new()),
            );
            let context = partition
                .with_session(session)
                .with_timer_failures(usize::from(!stop), category);
            let leaf = Leaf::new(Arc::new(Script::one_key(&[Step::Pass; 43], 3)), None);
            let handler = stack_for_queue(&leaf, &Log::default(), loader, queue.clone())?;
            let attempt = ReloadRun {
                limit: 3,
                before: None,
                shutdown: watch::channel(ShutdownPhase::default()).1,
                alert: &RetryAlert::default(),
            };
            let retry = Box::pin(handler.reload(context.clone(), timer, &attempt)).await;
            assert!(retry.is_none());
            assert_eq!(leaf.calls.load(Ordering::SeqCst), 3);
            let healed = category == Transient && !stop;
            assert_eq!(
                context.durable_scheduled(TimerType::DeferredMessage).len(),
                usize::from(stop)
            );
            assert_eq!(committed.load(Ordering::SeqCst), usize::from(healed));
            assert_eq!(aborted.load(Ordering::SeqCst), usize::from(!healed));
            assert_eq!(dedup.recorded().len(), if healed { 3 } else { 0 });
            assert_eq!(
                queue.get_next_deferred_message(&key).await?,
                (!healed).then_some((7, 0))
            );
            Ok(())
        })?;
    }
    Ok(())
}
