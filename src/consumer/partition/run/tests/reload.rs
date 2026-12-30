//! A retry timer flushes one ordered prefix and leaves the suffix reachable.

use super::*;
use crate::batch::tests::probe::{Entry, Script as Batch};
use crate::consumer::middleware::defer::decider::AlwaysDefer;
use crate::consumer::middleware::defer::message::MessageDeferHandler;
use crate::consumer::middleware::defer::message::handler::tests::{
    FailableLoader, FailableStore, StoreOp, TimerCapture,
};
use crate::consumer::middleware::defer::message::store::{
    MemoryMessageDeferStore, MessageDeferStore,
};
use crate::consumer::middleware::run::{FailedCall, ReloadRun};
use crate::consumer::middleware::tests::test_support::faults::FaultKind;
use crate::consumer::middleware::tests::test_support::{
    FlakyMarkerDedup, MockEventContext, RecordingTimer, create_test_trigger_with,
};
use crate::consumer::partition::dispatch::process_reload;
use crate::state::dirty::DirtyStore;
use crate::state::tests::support::session_over;
use crate::state::{EventRef, TimerEventRef};
use crate::telemetry::Telemetry;
use crate::timers::datetime::CompactDateTime;
use crate::timers::test_support::create_test_trigger;
use color_eyre::eyre::OptionExt;
use futures::StreamExt;
use std::iter::{once, repeat_n};
use std::sync::atomic::Ordering;
use tokio::sync::{Notify, watch};
use tokio::time::Instant;
use tokio::time::timeout;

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
    let mut script = Script::one_key(&[Step::Count; 43], limit);
    script.batch = batch;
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
    let telemetry = Telemetry::new();
    let events = telemetry.subscribe();
    let store = FailableStore::new(queue.clone(), TimerCapture::default());
    let handler = stack_for_queue(&leaf, &log, loader, &store, &telemetry)?;
    let (stream, timers, assignment) = setup_timer_manager().await?;
    let mut stream = std::pin::pin!(stream);
    let services = Services {
        timer_manager: &timers,
        state_manager: &manager,
        assignment: &assignment,
    };
    let mut count = 0;
    let retry = TimerType::DeferredMessage;
    let width = if fail_last { 2 } else { capacity.min(limit) };
    let empty = &offsets[..0];
    let crash = width == offsets.len();
    for (step, chunk) in once(empty)
        .chain(offsets.chunks(width))
        .chain(repeat_n(empty, if crash { offsets.len() } else { 1 }))
        .enumerate()
    {
        let interrupt = crash && step == 1;
        if interrupt {
            store
                .next_fault
                .set(Some((StoreOp::Remove, FaultKind::Transient)));
        } else if !crash && count == offsets.len() {
            queue.defer_first_message(&key, 42).await?;
        }
        let mut tag = None;
        if step == 0 || (!crash && chunk.is_empty()) {
            let trigger = create_test_trigger("k0", 0, retry)?;
            tag = Some(trigger.tag);
            timers.schedule_trigger(trigger).await?;
        }
        let timer = loop {
            let next = timeout(Duration::from_secs(60), stream.next())
                .await?
                .ok_or_eyre("no retry timer")?;
            if tag.is_none_or(|tag| next.trigger().tag == tag) {
                break next;
            }
            assert!(next.fire().await.is_none());
        };
        let start = CompactDateTime::now()?.epoch_seconds();
        let prior = events.len();
        let process = process_reload(timer, &handler, services, SpanRelation::default(), limit);
        Box::pin(process).await;
        assert_eq!(events.len() - prior, 2, "one dispatch and one outcome");
        count += chunk.len();
        let fault = store.next_fault.phase().take_consumed();
        assert_eq!(fault, interrupt.then_some(FaultKind::Transient));
        // After failed removal, each retry retires one known ID.
        let removed = if crash { step.saturating_sub(1) } else { count };
        let scheduled = timers.scheduled_times(&key, retry).await?;
        assert_eq!(scheduled.len(), usize::from(removed < offsets.len()));
        if count == 0 {
            assert_eq!(leaf.reads.lock().len(), 1);
        }
        assert_eq!(*leaf.commits.lock(), [7, 19, 42][..count]);
        assert_eq!(leaf.dedup.recorded().lock().len(), count);
        let head = offsets.get(removed).map(|&offset| {
            let failed = removed == 0 || fail_last && offset == 42;
            (offset, u32::from(failed))
        });
        assert_eq!(queue.get_next_deferred_message(&key).await?, head);
        if let Some((_, delay)) = head {
            let end = CompactDateTime::now()?.epoch_seconds();
            assert!((start + delay..=end + delay).contains(&scheduled[0].epoch_seconds()));
        }
    }
    assignment.advance(ShutdownPhase::Cancelling);

    let entries = log.entries().into_iter().filter(Entry::ok_flush);
    let flushes = entries.map(|entry| entry.records);
    let expected = [7, 19, 42];
    assert!(flushes.eq(batch.iter().flat_map(|_| expected.chunks(width))));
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
    loader: impl MessageLoader<Payload = Value> + 'static,
    queue: &impl MessageDeferStore,
    telemetry: &Telemetry,
) -> Result<impl RunHandler<Payload = Value> + EventHandler<Payload = Value>> {
    let inner = adapt_with_log(leaf.clone(), log)?;
    let (topic, partition) = (IDENTITY.topic.into(), IDENTITY.partition);
    retry(MessageDeferHandler {
        handler: DeduplicationHandler {
            inner,
            store: leaf.dedup.clone(),
        },
        loader,
        store: queue.clone(),
        decider: AlwaysDefer,
        config: defer_config()?,
        topic,
        partition,
        sender: telemetry.partition_sender(topic, partition),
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
            let handler =
                stack_for_queue(&leaf, &Log::default(), loader, &queue, &Telemetry::new())?;
            let (_signal, shutdown) = watch::channel(ShutdownPhase::default());
            let attempt = ReloadRun {
                limit: 3,
                before: None,
                shutdown,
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

/// A slow read must not hold the head or discard a verified prefix.
/// Drain stops calls. A shorter replay cannot transfer backoff across a gap.
#[test]
fn a_stalled_read_keeps_the_verified_prefix() -> Result<()> {
    for (blocked, drain, calls) in [(42, false, 2), (42, true, 1), (19, false, 1)] {
        paused(async {
            let key = Key::from("k0");
            let (loader, queue) = seed(&key, 3).await?;
            let mut loader = FailableLoader::new(loader);
            let entered = Arc::new(Notify::new());
            loader.stall = Some((blocked, entered.clone()));
            let leaf = Leaf::new(Arc::new(Script::one_key(&[Step::Pass; 43], 3)), None);
            let handler =
                stack_for_queue(&leaf, &Log::default(), loader, &queue, &Telemetry::new())?;
            let (signal, shutdown) = watch::channel(ShutdownPhase::default());
            let attempt = ReloadRun {
                limit: 3,
                before: (blocked == 19).then_some(FailedCall {
                    offset: 42,
                    after: 19,
                    transient: true,
                }),
                shutdown,
                alert: &RetryAlert::default(),
            };
            let trigger = create_test_trigger_with("k0", 1, TimerType::DeferredMessage);
            let fired = TimerEventRef::new(trigger.timer_type, trigger.time, trigger.tag);
            let (timer, committed, _) = RecordingTimer::new(trigger);
            let session = session_over(
                MemoryCellStore::new(MemoryCells::new()),
                leaf.dedup.clone(),
                MemoryLoader::<Value>::new(),
                &Arc::default(),
                StateKey::new(Uuid::new_v4(), key.clone()),
                EventRef::Timer(fired),
                Arc::new(DirtyStore::new()),
            );
            let context = MockEventContext::new().with_session(session);
            let mut run = Box::pin(handler.reload(context.clone(), timer, &attempt));
            tokio::select! {
                () = entered.notified() => {},
                _ = &mut run => bail!("the load did not reach {blocked}"),
            }
            if drain {
                signal.send(ShutdownPhase::Draining)?;
            }
            let start = Instant::now();
            assert!(run.await.is_none());
            ensure!(
                start.elapsed() <= Duration::from_millis(51),
                "the head waited {:?}",
                start.elapsed()
            );
            assert_eq!(committed.load(Ordering::SeqCst), 1);
            assert_eq!(*leaf.commits.lock(), [7, 19][..calls]);
            assert_eq!(
                queue.get_next_deferred_message(&key).await?,
                Some(([7, 19, 42][calls], 0))
            );
            assert_eq!(
                context.durable_scheduled(TimerType::DeferredMessage).len(),
                1
            );
            Ok(())
        })?;
    }
    Ok(())
}
