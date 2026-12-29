//! A retry timer flushes one ordered prefix and leaves the suffix reachable.

use super::*;
use crate::batch::tests::probe::Entry;
use crate::consumer::middleware::defer::DeferConfiguration;
use crate::consumer::middleware::defer::decider::AlwaysDefer;
use crate::consumer::middleware::defer::message::MessageDeferHandler;
use crate::consumer::middleware::defer::message::store::{
    MemoryMessageDeferStore, MessageDeferStore,
};
use crate::consumer::partition::dispatch::process_reload;
use crate::telemetry::Telemetry;
use crate::timers::TimerRequest;
use crate::timers::store::memory::memory_store;
use crate::timers::test_support::{own_past_slabs, setup_timer_manager_with_store, test_segment};
use color_eyre::eyre::OptionExt;
use futures::StreamExt;
use std::iter::once;
use std::pin::pin;
use std::time::Duration;
use tokio::time::timeout;
use tracing::Span;

#[test]
fn deferred_run_flushes_only_the_available_prefix() -> Result<()> {
    for (capacity, limit) in [(3, 3), (3, 2), (2, 3), (1, 3)] {
        paused(prefix(capacity, limit))?;
    }
    Ok(())
}

async fn prefix(capacity: usize, limit: usize) -> Result<()> {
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
        batch: Some(PLAIN),
        ..Script::one_key(&[Step::Count; 43], limit)
    };
    script.messages[7].1 = Step::Heals(2);
    let leaf = Leaf::new(Arc::new(script), None);
    let log = Log::default();
    let inner = adapt_with_log(leaf.clone(), &log)?;
    let manager = test_manager(
        MemoryCellStore::new(MemoryCells::new()),
        leaf.dedup.clone(),
        registry()?,
        Uuid::new_v4(),
        (),
        loader.clone(),
    );
    let handler = retry(MessageDeferHandler {
        handler: DeduplicationHandler {
            inner,
            store: leaf.dedup.clone(),
        },
        loader,
        store: queue.clone(),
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
    })?;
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
    for chunk in once(&offsets[..0]).chain(offsets.chunks(capacity.min(limit))) {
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
        let head = offsets
            .get(count)
            .map(|&offset| (offset, u32::from(count == 0)));
        assert_eq!(queue.get_next_deferred_message(&key).await?, head);
    }
    let flushes: Vec<_> = log
        .entries()
        .into_iter()
        .filter(Entry::ok_flush)
        .map(|entry| entry.records)
        .collect();
    assert_eq!(
        flushes,
        [7, 19, 42].chunks(capacity.min(limit)).collect::<Vec<_>>()
    );
    assignment.advance(ShutdownPhase::Cancelling);
    Ok(())
}
