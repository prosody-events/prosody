//! A run settles as its messages settle alone.
//!
//! The harness drives the dispatch of each key the way a key manager does:
//! the first message alone, then each unit that `Runs` takes from the queue.
//! The stack is retry, the dedup filter with its fold, and the leaf adapter.
//! The model processes each message alone, in offset order.

use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use color_eyre::eyre::{Result, ensure};
use crossbeam_utils::CachePadded;
use quickcheck::QuickCheck;
use serde_json::{Value, json};
use tokio::runtime::Builder;
use uuid::Uuid;

use super::{Alerts, process_run};
use crate::codec::JsonCodec;
use crate::consumer::EventHandler;
use crate::consumer::message::{ConsumerMessageValue, UncommittedEvent};
use crate::consumer::middleware::deduplication::{
    DedupIdentity, DeduplicationHandler, DeduplicationStore, MemoryDeduplicationStore,
    dedup_uuid_for_message,
};
use crate::consumer::middleware::providers::LeafHandler;
use crate::consumer::middleware::retry::RetryHandler;
use crate::consumer::middleware::run::RunHandler;
use crate::consumer::middleware::tests::test_support::faults::retry;
use crate::consumer::middleware::tests::test_support::{
    committed_json_value, create_test_message_from,
};
use crate::consumer::partition::dispatch::{Services, process_event};
use crate::consumer::partition::keyed::{Arrival, Gather, Runs, Singles, Unit};
use crate::consumer::partition::offsets::OffsetTracker;
use crate::consumer::partition::{ShutdownPhase, Strategy};
use crate::error::ErrorCategory;
use crate::loader::{MemoryLoader, MessageLoader};
use crate::otel::SpanRelation;
use crate::state::descriptor::value_state;
use crate::state::manager::{PartitionStateManager, test_manager};
use crate::state::memory::{MemoryCellStore, MemoryCells};
use crate::state::registry::{CollectionDef, CollectionDefRegistry};
use crate::state::session::EventSession;
use crate::state::tests::cell_suite::{FailingCellStore, Poison};
use crate::state::{StateKey, StateName};
use crate::timers::store::SegmentVersion;
use crate::timers::store::adapter::TableAdapter;
use crate::timers::store::memory::InMemoryTriggerStore;
use crate::timers::test_support::setup_timer_manager;
use leaf::{Leaf, Script, Step};

/// The trigger store of the test timer manager.
type Adapter = TableAdapter<InMemoryTriggerStore>;

/// The handler stack of the harness.
type Stack = RetryHandler<DeduplicationHandler<LeafHandler<Leaf>, MemoryDeduplicationStore>>;

/// A queue entry of the test partition.
type Event = UncommittedEvent<Adapter, Value>;

/// The count of keys in a script.
const KEYS: u8 = 3;

/// The collection that counts the settled messages of a key.
const COUNT: &str = "count";

/// The collection whose stage writes the store rejects.
const POISON: &str = "poison";

/// The dedup identity of the test partition.
const IDENTITY: DedupIdentity<'static> = DedupIdentity {
    version: "1",
    group_id: "test-group",
    topic: "test-topic",
    partition: 0,
};

/// Each key's count, the dedup records, the committed offsets, and the
/// apply hooks equal the model of messages processed alone. The commit hooks
/// of each key fire in offset order. Every call reads the count that the
/// key's earlier messages settled, so each call of a run reads the writes of
/// the calls before it. Stage rejections inside runs, failed calls, and
/// refused commits and rollbacks split a run, and the split loses no
/// message's writes.
#[test]
fn prop_run_settles_as_singles() {
    fn property(script: Script) -> Result<bool> {
        Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()?
            .block_on(run(script))?;
        Ok(true)
    }
    QuickCheck::new().quickcheck(property as fn(Script) -> Result<bool>);
}

async fn run(script: Script) -> Result<()> {
    let raw = MemoryCellStore::new(MemoryCells::new());
    let cell = FailingCellStore::with_handle(raw.clone(), Arc::default());
    cell.set_poison(Some(Poison::WriteProvisional(
        StateName::try_new(POISON)?,
        ErrorCategory::Permanent,
    )));
    let dedup = MemoryDeduplicationStore::new();
    let mut registry = CollectionDefRegistry::default();
    for name in [COUNT, POISON] {
        registry.register(&value_state::<JsonCodec>(name), CollectionDef::new(None))?;
    }
    let segment = Uuid::new_v4();
    let manager = test_manager(
        cell,
        dedup.clone(),
        Arc::new(registry),
        segment,
        (),
        MemoryLoader::<Value>::new(),
    );
    let (_stream, timers, shutdown) = setup_timer_manager().await?;
    let shutdown_rx = shutdown.subscribe();
    let services = Services {
        shutdown_rx: &shutdown_rx,
        timer_manager: &timers,
        state_manager: &manager,
    };

    let script = Arc::new(script);
    let total = script.messages.len();
    let leaf = Leaf::new(script.clone(), None);
    let handler: Stack = retry(DeduplicationHandler {
        inner: LeafHandler::new(leaf.clone()),
        store: dedup.clone(),
    })?;

    let tracker = tracker(total);
    let (events, ids) = events(&script, &tracker).await?;
    let mut queues: [VecDeque<Event>; KEYS as usize] = Default::default();
    for (key, event) in events {
        queues[usize::from(key)].push_back(event);
    }
    let runs = Runs::new(script.limit);
    for queue in queues {
        drain(queue, runs, &handler, services).await;
    }

    let last = i64::try_from(total)? - 1;
    ensure!(
        tracker.shutdown().await == Some(last),
        "an offset never committed"
    );
    let mut counts = [0_i64; KEYS as usize];
    let mut settled = Vec::with_capacity(total);
    for (index, &(key, step)) in script.messages.iter().enumerate() {
        settled.push(counts[usize::from(key)]);
        let records = step != Step::Poison;
        ensure!(
            dedup.exists(ids[index]).await? == records,
            "message {index}: the dedup record differs"
        );
        if matches!(step, Step::Count | Step::Heals(_) | Step::Commit) {
            counts[usize::from(key)] += 1;
        }
    }
    for (key, count) in counts.iter().enumerate() {
        let state = StateKey::new(segment, Arc::from(format!("k{key}")));
        let stored = committed_json_value(&raw, state, COUNT).await?;
        let expected = (*count > 0).then(|| json!(count));
        ensure!(
            stored == expected,
            "key {key}: count {stored:?}, model {expected:?}"
        );
    }
    for &(index, read) in leaf.reads.lock().iter() {
        ensure!(
            read == settled[index],
            "message {index} read {read}, model {}",
            settled[index]
        );
    }
    let (calls, hooks) = (
        leaf.calls.load(Ordering::SeqCst),
        leaf.hooks.load(Ordering::SeqCst),
    );
    ensure!(calls == hooks, "{calls} calls got {hooks} apply hooks");
    let commits = leaf.commits.lock();
    for key in 0..KEYS {
        let order = commits
            .iter()
            .filter(|&&index| script.messages[index].0 == key);
        ensure!(
            order.is_sorted_by(|earlier, later| earlier < later),
            "key {key}: the commit hooks {commits:?} are not in offset order"
        );
    }
    shutdown.send_replace(ShutdownPhase::Cancelling);
    Ok(())
}

/// An offset tracker for `total` messages.
fn tracker(total: usize) -> OffsetTracker {
    let version = Arc::new(CachePadded::new(AtomicUsize::new(0)));
    OffsetTracker::new(
        "test-topic".into(),
        0,
        total + 1,
        Duration::from_secs(5),
        version,
    )
}

/// One uncommitted message for each message of `script`, with its key, and
/// the dedup ids in offset order.
async fn events(script: &Script, tracker: &OffsetTracker) -> Result<(Vec<(u8, Event)>, Vec<Uuid>)> {
    let total = script.messages.len();
    let (mut events, mut ids) = (Vec::with_capacity(total), Vec::with_capacity(total));
    for (offset, &(key, _)) in script.messages.iter().enumerate() {
        let offset = i64::try_from(offset)?;
        let message = create_test_message_from(ConsumerMessageValue {
            key: Arc::from(format!("k{key}")),
            offset,
            payload: Value::Null,
            ..Default::default()
        })?;
        ids.push(dedup_uuid_for_message(IDENTITY, &message));
        let message = message.into_uncommitted(tracker.take(offset).await?);
        events.push((key, UncommittedEvent::Message(message)));
    }
    Ok((events, ids))
}

/// Processes one key's queue as a key manager does: the first message alone,
/// then each unit that `runs` takes from the queue.
async fn drain<T, M>(
    mut queue: VecDeque<Event>,
    runs: Option<Runs>,
    handler: &T,
    services: Services<'_, Adapter, M>,
) where
    T: RunHandler<Payload = Value> + EventHandler<Payload = Value>,
    M: PartitionStateManager<Session: EventSession<Loader: MessageLoader<Payload = Value>>>,
{
    let mut arrival = Arrival::Free;
    while let Some(head) = queue.pop_front() {
        let unit = match runs {
            Some(runs) if arrival == Arrival::Queued => runs.gather(head, &mut queue),
            _ => Unit::One(head),
        };
        match unit {
            Unit::One(event) => {
                Box::pin(process_event(
                    event,
                    arrival,
                    handler,
                    services,
                    IDENTITY,
                    SpanRelation::default(),
                ))
                .await;
            }
            Unit::Run(run) => {
                let alerts = Alerts::default();
                Box::pin(process_run(run, handler, services, IDENTITY, &alerts)).await;
            }
        }
        arrival = Arrival::Queued;
    }
}

/// `Singles` and a run limit below 2 keep the V4 layout. Runs raise it to V5.
#[test]
fn layout_follows_the_run_limit() {
    assert_eq!(Strategy::<Stack>::layout(Singles), SegmentVersion::V4);
    for limit in 0..=128 {
        let expected = if limit > 1 {
            SegmentVersion::V5
        } else {
            SegmentVersion::V4
        };
        assert_eq!(Strategy::<Stack>::layout(Runs::new(limit)), expected);
    }
}

mod crash;
mod gates;
mod leaf;
mod shutdown;
