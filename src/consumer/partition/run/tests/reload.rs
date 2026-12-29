//! A retry timer flushes one ordered prefix and leaves the suffix reachable.

use super::*;
use crate::batch::tests::probe::{Entry, Script as Batch};
use crate::consumer::middleware::defer::DeferConfiguration;
use crate::consumer::middleware::defer::decider::AlwaysDefer;
use crate::consumer::middleware::defer::message::MessageDeferHandler;
use crate::consumer::middleware::defer::message::store::{
    MemoryMessageDeferStore, MessageDeferStore,
};
use crate::consumer::middleware::run::ReloadRun;
use crate::consumer::middleware::tests::test_support::{
    MockEventContext, RecordingTimer, create_test_trigger_with, recording_session,
};
use crate::consumer::partition::dispatch::process_reload;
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
        paused(prefix(capacity, limit, Some(PLAIN), None))?;
    }
    for batch in [None, Some(PLAIN)] {
        paused(prefix(3, 3, batch, Some(42)))?;
    }
    Ok(())
}

async fn prefix(
    capacity: usize,
    limit: usize,
    batch: Option<Batch>,
    failure: Option<usize>,
) -> Result<()> {
    let key = Key::from("k0");
    let (topic, partition) = (IDENTITY.topic.into(), IDENTITY.partition);
    let loader = MemoryLoader::with_capacity(capacity);
    let queue = MemoryMessageDeferStore::new();
    let offsets = [7, 19, 42];
    for offset in offsets {
        loader.store_message(topic, partition, offset, key.clone(), Value::Null);
        if offset == 7 {
            queue.defer_first_message(&key, offset).await?;
        } else {
            queue.defer_additional_message(&key, offset).await?;
        }
    }
    let mut script = Script {
        batch,
        ..Script::one_key(&[Step::Count; 43], limit)
    };
    script.messages[7].1 = Step::Heals(2);
    if let Some(index) = failure {
        script.messages[index].1 = Step::Heals(2);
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
    let width = if failure.is_some() {
        2
    } else {
        capacity.min(limit)
    };
    for chunk in once(&offsets[..0]).chain(offsets.chunks(width)) {
        // CompactDateTime uses wall time. Move the retry into an owned slab.
        let request = TimerRequest::new(key.clone(), past, retry, Span::current());
        timers.clear_and_schedule(request).await?;
        let timer = timeout(Duration::from_secs(60), stream.next())
            .await?
            .ok_or_eyre("no retry timer")?;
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
            (
                offset,
                u32::from(count == 0 || failure == Some(42) && offset == 42),
            )
        });
        assert_eq!(queue.get_next_deferred_message(&key).await?, head);
    }
    assignment.advance(ShutdownPhase::Cancelling);
    check_flushes(&log, width, batch.is_some());
    Ok(())
}

fn check_flushes(log: &Log, width: usize, batched: bool) {
    let flushes: Vec<_> = log
        .entries()
        .into_iter()
        .filter(Entry::ok_flush)
        .map(|entry| entry.records)
        .collect();
    if batched {
        assert_eq!(flushes, [7, 19, 42].chunks(width).collect::<Vec<_>>());
    } else {
        assert_eq!(flushes.len(), 0);
    }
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
        config: DeferConfiguration::builder()
            .enabled(true)
            .base(Duration::from_secs(1))
            .max_delay(Duration::from_hours(1))
            .failure_threshold(0.9_f64)
            .build()?,
        topic,
        partition,
        sender: Telemetry::new().partition_sender(topic, partition),
        source: Arc::from(IDENTITY.group_id),
        dedup_version: Arc::from(IDENTITY.version),
    })
}

#[test]
fn rejected_replacement_keeps_the_original_timer() -> Result<()> {
    paused(async {
        let trigger = create_test_trigger_with("k0", 1, TimerType::DeferredMessage);
        let key = trigger.key.clone();
        let fired = TimerEventRef::new(trigger.timer_type, trigger.time, trigger.tag);
        let (timer, committed, aborted) = RecordingTimer::new(trigger);
        let (session, _, _, recorded) = recording_session(
            CollectionDefRegistry::default(),
            StateKey::new(Uuid::new_v4(), key.clone()),
            EventRef::Timer(fired),
        );
        let context = MockEventContext::new()
            .with_session(session)
            .with_timer_failures(1, ErrorCategory::Permanent);
        let loader = MemoryLoader::new();
        let queue = MemoryMessageDeferStore::new();
        queue.defer_first_message(&key, 0).await?;
        queue.defer_additional_message(&key, 1).await?;
        for offset in 0..2 {
            loader.store_message(
                IDENTITY.topic.into(),
                IDENTITY.partition,
                offset,
                key.clone(),
                Value::Null,
            );
        }
        let leaf = Leaf::new(Arc::new(Script::one_key(&[Step::Pass; 2], 2)), None);
        let handler = stack_for_queue(&leaf, &Log::default(), loader, queue.clone())?;
        let attempt = ReloadRun {
            limit: 2,
            before: None,
            shutdown: watch::channel(ShutdownPhase::default()).1,
            alert: &RetryAlert::default(),
        };
        let retry = Box::pin(handler.reload(context, timer, &attempt)).await;
        assert!(retry.is_none());
        assert_eq!(leaf.calls.load(Ordering::SeqCst), 2);
        assert_eq!(committed.load(Ordering::SeqCst), 0);
        assert_eq!(aborted.load(Ordering::SeqCst), 1);
        assert_eq!(recorded.lock().len(), 0);
        assert_eq!(queue.get_next_deferred_message(&key).await?, Some((0, 0)));
        Ok(())
    })
}
