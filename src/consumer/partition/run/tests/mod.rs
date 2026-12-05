//! A run settles as its messages settle alone.
//!
//! The harness drives the dispatch of each key the way a key manager does:
//! the first message alone, then each unit that `Runs` takes from the queue.
//! The stack is retry, the dedup filter with its fold, and the leaf adapter.
//! The model processes each message alone, in offset order.

use std::collections::VecDeque;
use std::future::{Future, ready};
use std::iter::{empty, once};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use color_eyre::eyre::{Result, ensure};
use crossbeam_utils::CachePadded;
use parking_lot::Mutex;
use quickcheck::{Arbitrary, Gen, QuickCheck};
use serde_json::{Value, json};
use tokio::runtime::Builder;
use uuid::Uuid;

use super::{Alerts, process_run};
use crate::codec::JsonCodec;
use crate::consumer::event_context::EventContext;
use crate::consumer::message::{ConsumerMessage, ConsumerMessageValue, UncommittedEvent};
use crate::consumer::middleware::FallibleHandler;
use crate::consumer::middleware::deduplication::{
    DedupIdentity, DeduplicationHandler, DeduplicationStore, MemoryDeduplicationStore,
    dedup_uuid_for_message,
};
use crate::consumer::middleware::providers::LeafHandler;
use crate::consumer::middleware::retry::RetryHandler;
use crate::consumer::middleware::run::RunHandler;
use crate::consumer::middleware::tests::test_support::faults::retry;
use crate::consumer::middleware::tests::test_support::{
    TestError, committed_json_value, create_test_message_from,
};
use crate::consumer::partition::dispatch::{Services, process_event};
use crate::consumer::partition::keyed::{Arrival, Gather, Runs, Singles, Unit};
use crate::consumer::partition::offsets::OffsetTracker;
use crate::consumer::partition::{ShutdownPhase, Strategy};
use crate::consumer::{DemandType, EventHandler};
use crate::error::ErrorCategory;
use crate::loader::{MemoryLoader, MessageLoader};
use crate::otel::SpanRelation;
use crate::state::descriptor::{Registered, value_state};
use crate::state::manager::{PartitionStateManager, test_manager};
use crate::state::memory::{MemoryCellStore, MemoryCells};
use crate::state::registry::{CollectionDef, CollectionDefRegistry};
use crate::state::session::EventSession;
use crate::state::tests::cell_suite::{FailingCellStore, Poison};
use crate::state::{StateKey, StateName};
use crate::timers::Trigger;
use crate::timers::store::SegmentVersion;
use crate::timers::store::adapter::TableAdapter;
use crate::timers::store::memory::InMemoryTriggerStore;
use crate::timers::test_support::setup_timer_manager;
use shutdown::Signal;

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

/// What a message does in each of its attempts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Step {
    /// Increments the key's count.
    Count,
    /// Increments the count, then fails `Permanent`.
    Permanent,
    /// Increments the count, and fails `Transient` until this attempt.
    Heals(usize),
    /// Writes only the poisoned collection, so its stage is rejected.
    Poison,
    /// Increments the count, then commits it mid-handler.
    Commit,
    /// Increments the count, then rolls it back mid-handler.
    Rollback,
    /// Increments the count, then fails `Terminal`.
    Terminal,
}

/// The messages of the partition in offset order, as (key, step), and the
/// run limit.
#[derive(Clone, Debug)]
struct Script {
    messages: Vec<(u8, Step)>,
    limit: usize,
}

/// The leaf: runs each message's step, and records what each call read and
/// how many calls and hooks ran. With a signal, call `at` sends its phase.
#[derive(Clone)]
struct Leaf {
    script: Arc<Script>,
    attempts: Arc<[AtomicUsize]>,
    reads: Arc<Mutex<Vec<(usize, i64)>>>,
    calls: Arc<AtomicUsize>,
    hooks: Arc<AtomicUsize>,
    signal: Option<Signal>,
}

impl Leaf {
    fn new(script: Arc<Script>) -> Self {
        let attempts = (0..script.messages.len())
            .map(|_| AtomicUsize::new(0))
            .collect();
        Self {
            script,
            attempts,
            reads: Arc::default(),
            calls: Arc::default(),
            hooks: Arc::default(),
            signal: None,
        }
    }

    async fn run<C: EventContext<Payload = Value>>(
        &self,
        context: C,
        index: usize,
    ) -> Result<(), TestError> {
        let calls = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
        if let Some(signal) = &self.signal
            && signal.at == calls
        {
            signal.shutdown.send_replace(signal.phase);
        }
        let attempt = self.attempts[index].fetch_add(1, Ordering::SeqCst) + 1;
        let step = self.script.messages[index].1;
        if step == Step::Poison {
            let poison = context
                .state(Registered::new(value_state::<JsonCodec>(POISON)))
                .map_err(|_| TestError(ErrorCategory::Terminal))?;
            return poison
                .set(json!(index))
                .await
                .map(drop)
                .map_err(|_| TestError(ErrorCategory::Terminal));
        }

        let count = context
            .state(Registered::new(value_state::<JsonCodec>(COUNT)))
            .map_err(|_| TestError(ErrorCategory::Terminal))?;
        let read = count
            .get()
            .await
            .map_err(|_| TestError(ErrorCategory::Terminal))?
            .and_then(|value| value.as_i64())
            .unwrap_or_default();
        self.reads.lock().push((index, read));
        count
            .set(json!(read + 1))
            .await
            .map_err(|_| TestError(ErrorCategory::Terminal))?;
        match step {
            Step::Permanent => Err(TestError(ErrorCategory::Permanent)),
            Step::Terminal => Err(TestError(ErrorCategory::Terminal)),
            Step::Heals(at) if attempt < at => Err(TestError(ErrorCategory::Transient)),
            // A refused commit in a run fails the call. The run splits, and
            // the message commits alone.
            Step::Commit => count
                .commit()
                .await
                .map(drop)
                .map_err(|_| TestError(ErrorCategory::Transient)),
            // A refused rollback in a run splits it. Alone, the rollback
            // discards the increment.
            Step::Rollback => {
                count.rollback().await;
                Ok(())
            }
            // A count or a healed step. A poison step returned above.
            _ => Ok(()),
        }
    }
}

impl FallibleHandler for Leaf {
    type Error = TestError;
    type Output = ();
    type Payload = Value;

    async fn on_message<C>(
        &self,
        context: C,
        message: ConsumerMessage<Value>,
        _demand_type: DemandType,
    ) -> Result<(), TestError>
    where
        C: EventContext<Payload = Value>,
    {
        let index =
            usize::try_from(message.offset()).map_err(|_| TestError(ErrorCategory::Terminal))?;
        self.run(context, index).await
    }

    fn on_excise<C>(
        &self,
        _context: C,
        _message: ConsumerMessage<()>,
        _demand_type: DemandType,
    ) -> impl Future<Output = Result<(), TestError>> + Send
    where
        C: EventContext<Payload = Value>,
    {
        ready(Ok(()))
    }

    fn on_timer<C>(
        &self,
        _context: C,
        _trigger: Trigger,
        _demand_type: DemandType,
    ) -> impl Future<Output = Result<(), TestError>> + Send
    where
        C: EventContext<Payload = Value>,
    {
        ready(Ok(()))
    }

    async fn after_commit<C>(&self, _context: C, _result: Result<(), TestError>)
    where
        C: EventContext<Payload = Value>,
    {
        self.hooks.fetch_add(1, Ordering::SeqCst);
    }

    async fn after_abort<C>(&self, _context: C, _result: Result<(), TestError>)
    where
        C: EventContext<Payload = Value>,
    {
        self.hooks.fetch_add(1, Ordering::SeqCst);
    }

    async fn shutdown(self) {}
}

impl Arbitrary for Step {
    fn arbitrary(g: &mut Gen) -> Self {
        match u8::arbitrary(g) % 11 {
            0 => Self::Permanent,
            1 => Self::Heals(usize::arbitrary(g) % 2 + 2),
            2 => Self::Poison,
            3 => Self::Commit,
            4 => Self::Rollback,
            _ => Self::Count,
        }
    }

    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        match self {
            Self::Count => Box::new(empty()),
            _ => Box::new(once(Self::Count)),
        }
    }
}

impl Arbitrary for Script {
    fn arbitrary(g: &mut Gen) -> Self {
        let len = usize::arbitrary(g) % 16 + 1;
        Self {
            messages: (0..len)
                .map(|_| (u8::arbitrary(g) % KEYS, Step::arbitrary(g)))
                .collect(),
            limit: usize::arbitrary(g) % 6 + 1,
        }
    }

    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        let limit = self.limit;
        Box::new(
            self.messages
                .shrink()
                .filter(|m| !m.is_empty())
                .map(move |messages| Self { messages, limit }),
        )
    }
}

/// Each key's count, the dedup records, the committed offsets, and the
/// apply hooks equal the model of messages processed alone. Every call reads
/// the count that the key's earlier messages settled, so each call of a run
/// reads the writes of the calls before it. Stage rejections inside runs,
/// failed calls, and refused commits and rollbacks split a run, and the split
/// loses no message's writes.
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
    let leaf = Leaf::new(script.clone());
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
mod shutdown;
