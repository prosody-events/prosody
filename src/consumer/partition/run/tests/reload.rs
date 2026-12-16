//! A crash at any point of a deferred reload loses no message and applies
//! none twice.
//!
//! The first owner fires the retry timer of one key until its defer queue
//! drains. One store step can stall, and then the owner's future drops, as at
//! a crash. A stage write can stall in the same way. The leaf can also start
//! the shutdown of the partition. Then a new owner takes the same cells, the
//! same dedup records, the same defer queue, and the same timer rows, and
//! fires the timers until none remains.

use std::future::pending;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use color_eyre::eyre::{OptionExt, Result, bail, ensure, eyre};
use futures::{Stream, StreamExt, pin_mut};
use quickcheck::{Arbitrary, Gen, QuickCheck};
use serde_json::{Value, json};
use tokio::sync::watch;
use tokio::time::timeout;
use tracing::Span;
use uuid::Uuid;

use super::crash::Stalled;
use super::shutdown::Signal;
use super::{Adapted, Adapter, COUNT, IDENTITY, Leaf, Script, Step, adapt, registry};
use crate::consumer::EventHandler;
use crate::consumer::message::UncommittedEvent;
use crate::consumer::middleware::deduplication::{
    DedupIdentity, DeduplicationHandler, DeduplicationStore, MemoryDeduplicationStore, dedup_uuid,
};
use crate::consumer::middleware::defer::config::DeferConfiguration;
use crate::consumer::middleware::defer::decider::AlwaysDefer;
use crate::consumer::middleware::defer::message::handler::MessageDeferHandler;
use crate::consumer::middleware::defer::message::store::memory::MemoryMessageDeferStore;
use crate::consumer::middleware::defer::message::store::{
    MessageDeferStore, MessageRetryCompletionResult,
};
use crate::consumer::middleware::retry::RetryHandler;
use crate::consumer::middleware::tests::test_support::faults::retry;
use crate::consumer::middleware::tests::test_support::{committed_json_value, paused};
use crate::consumer::partition::ShutdownPhase;
use crate::consumer::partition::dispatch::{Services, process_event};
use crate::error::ErrorCategory;
use crate::loader::{MemoryLoader, MessageLoader};
use crate::otel::SpanRelation;
use crate::state::manager::{PartitionStateManager, test_manager};
use crate::state::memory::{MemoryCellStore, MemoryCells};
use crate::state::session::EventSession;
use crate::state::tests::cell_suite::{FailingCellStore, Poison};
use crate::state::{StateKey, StateName};
use crate::telemetry::Telemetry;
use crate::timers::datetime::CompactDateTime;
use crate::timers::store::memory::memory_store;
use crate::timers::test_support::{own_past_slabs, setup_timer_manager_with_store, test_segment};
use crate::timers::{PendingTimer, TimerManager, TimerType, Trigger};
use crate::{Key, Offset, Topic};

/// The reload stack: retry, then the message defer layer over the dedup
/// filter and the leaf handler.
type Reload<D> = RetryHandler<
    MessageDeferHandler<
        DeduplicationHandler<Adapted, D>,
        Crashing,
        MemoryLoader<Value>,
        AlwaysDefer,
    >,
>;

/// The key whose queue the property drains.
const KEY: &str = "k0";

/// The longest time that one owner runs. Only a crash reaches it.
const CRASH: Duration = Duration::from_secs(600);

/// What the call of one deferred message does.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Entry {
    /// Adds its index to the count.
    Counts,
    /// Adds its index to the count, and fails `Transient` once.
    Heals,
    /// Adds its index to the count, then fails `Permanent`.
    Rejects,
    /// The loader cannot find the message.
    Missing,
}

/// Where the first owner stops. The ordinal counts the calls of the step.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Crash {
    /// No step stalls.
    Never,
    /// The read of the queue head stalls, before the call.
    Read(usize),
    /// Every stage write of the count fails `Terminal`, during the call.
    Stage,
    /// Every promote of the count fails `Terminal`, after the retry timer.
    Promote,
    /// The dedup record of an entry's message stalls, after its promote.
    Record(usize),
    /// The removal stalls, before the removal or, with `after`, after it.
    Remove { at: usize, after: bool },
    /// The leaf starts the shutdown of the partition at this call.
    Shutdown(usize),
}

/// The deferred messages of the key in offset order, where the first owner
/// stops, and how many promotes of the count fail `Transient` first.
#[derive(Clone, Debug)]
struct ReloadTrace {
    entries: Vec<Entry>,
    crash: Crash,
    flaky: u8,
}

/// A defer store whose selected call stalls, as at a crash.
#[derive(Clone)]
struct Crashing {
    inner: MemoryMessageDeferStore,
    crash: Crash,
    reads: Arc<AtomicUsize>,
    removals: Arc<AtomicUsize>,
}

impl Arbitrary for Entry {
    fn arbitrary(g: &mut Gen) -> Self {
        *g.choose(&[Self::Counts, Self::Heals, Self::Rejects, Self::Missing])
            .unwrap_or(&Self::Counts)
    }
}

impl Arbitrary for ReloadTrace {
    fn arbitrary(g: &mut Gen) -> Self {
        let entries: Vec<Entry> = (0..=usize::arbitrary(g) % 5)
            .map(|_| Entry::arbitrary(g))
            .collect();
        let at = usize::arbitrary(g) % (2 * entries.len()) + 1;
        let crash = match u8::arbitrary(g) % 7 {
            0 => Crash::Never,
            1 => Crash::Read(at),
            2 => Crash::Stage,
            3 => Crash::Promote,
            4 => Crash::Record(at % entries.len()),
            5 => Crash::Remove {
                at,
                after: bool::arbitrary(g),
            },
            _ => Crash::Shutdown(at),
        };
        Self {
            entries,
            crash,
            flaky: u8::arbitrary(g) % 3,
        }
    }

    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        let (crash, flaky) = (self.crash, self.flaky);
        Box::new(
            self.entries
                .shrink()
                .filter(|entries| !entries.is_empty())
                .map(move |entries| Self {
                    entries,
                    crash,
                    flaky,
                }),
        )
    }
}

impl Crashing {
    fn new(inner: MemoryMessageDeferStore, crash: Crash) -> Self {
        Self {
            inner,
            crash,
            reads: Arc::default(),
            removals: Arc::default(),
        }
    }
}

impl MessageDeferStore for Crashing {
    type Error = <MemoryMessageDeferStore as MessageDeferStore>::Error;

    async fn defer_first_message(&self, key: &Key, offset: Offset) -> Result<(), Self::Error> {
        self.inner.defer_first_message(key, offset).await
    }

    async fn complete_through(
        &self,
        key: &Key,
        through: Offset,
        retry_count: u32,
    ) -> Result<MessageRetryCompletionResult, Self::Error> {
        let call = self.removals.fetch_add(1, Ordering::SeqCst) + 1;
        let stalls = |after| self.crash == Crash::Remove { at: call, after };
        if stalls(false) {
            pending::<()>().await;
        }
        let result = self.inner.complete_through(key, through, retry_count).await;
        if stalls(true) {
            pending::<()>().await;
        }
        result
    }

    async fn get_next_deferred_message(
        &self,
        key: &Key,
    ) -> Result<Option<(Offset, u32)>, Self::Error> {
        let call = self.reads.fetch_add(1, Ordering::SeqCst) + 1;
        if self.crash == Crash::Read(call) {
            pending::<()>().await;
        }
        self.inner.get_next_deferred_message(key).await
    }

    async fn append_deferred_message(&self, key: &Key, offset: Offset) -> Result<(), Self::Error> {
        self.inner.append_deferred_message(key, offset).await
    }

    async fn set_retry_count(&self, key: &Key, retry_count: u32) -> Result<(), Self::Error> {
        self.inner.set_retry_count(key, retry_count).await
    }

    async fn delete_key(&self, key: &Key) -> Result<(), Self::Error> {
        self.inner.delete_key(key).await
    }
}

/// After the new owner, the count lists each loaded message that succeeds,
/// once and in offset order. No queue entry and no retry timer remain. This
/// holds for a crash at each step of a reload: before the read of the head,
/// during the stage, between the retry timer and the promote, between the
/// promote and the dedup record, before the removal, and between the removal
/// and the timer clear. It holds for a shutdown during any call too.
#[test]
fn prop_crashed_reload_applies_each_message_once() {
    QuickCheck::new().quickcheck((|trace| paused(crash(trace))) as fn(ReloadTrace) -> Result<()>);
}

async fn crash(trace: ReloadTrace) -> Result<()> {
    let key = Key::from(KEY);
    let steps: Vec<Step> = trace
        .entries
        .iter()
        .map(|entry| match entry {
            Entry::Counts | Entry::Missing => Step::Count,
            Entry::Heals => Step::Heals(2),
            Entry::Rejects => Step::Permanent,
        })
        .collect();
    let script = Arc::new(Script::one_key(&steps, 1));
    let (loader, queue) = seed(&trace.entries).await?;

    let raw = MemoryCellStore::new(MemoryCells::new());
    let cell = FailingCellStore::with_handle(raw.clone(), Arc::default());
    let count = StateName::try_new(COUNT)?;
    cell.set_poison(Some(match trace.crash {
        Crash::Stage => Poison::WriteProvisional(count, ErrorCategory::Terminal),
        Crash::Promote => Poison::Collection(count, ErrorCategory::Terminal),
        _ => {
            let flaky = Poison::Collection(count, ErrorCategory::Transient);
            Poison::Limited(Box::new(flaky), trace.flaky.into())
        }
    }));
    let dedup = MemoryDeduplicationStore::new();
    let blocked = match trace.crash {
        Crash::Record(index) => id(Offset::try_from(index)?),
        _ => Uuid::nil(),
    };
    let stalled = Stalled {
        inner: dedup.clone(),
        blocked,
    };
    let segment = Uuid::new_v4();
    let timers = memory_store(test_segment("reload", 300_u32));
    own_past_slabs(&timers).await?;

    // The first owner, which can crash.
    let telemetry = Telemetry::new();
    let (stream, first, shutdown) =
        setup_timer_manager_with_store(timers.clone(), ShutdownPhase::Running, &telemetry).await?;
    let shutdown = Arc::new(shutdown);
    let signal = match trace.crash {
        Crash::Shutdown(at) => Some(Signal {
            at,
            phase: ShutdownPhase::Cancelling,
            shutdown: shutdown.clone(),
        }),
        _ => None,
    };
    let leaf = Leaf::new(script.clone(), signal);
    let store = Crashing::new(queue.clone(), trace.crash);
    let handler = reload(leaf, stalled.clone(), store, loader.clone())?;
    let manager = test_manager(cell, stalled, registry()?, segment, (), loader.clone());
    let now = CompactDateTime::now()?;
    let fire = Trigger::new(
        key.clone(),
        now,
        TimerType::DeferredMessage,
        Span::current(),
    );
    first.schedule_trigger(fire).await?;
    let shutdown_rx = shutdown.subscribe();
    let services = Services {
        shutdown_rx: &shutdown_rx,
        timer_manager: &first,
        state_manager: &manager,
    };
    let bound = 6 * trace.entries.len() + 4;
    if let Ok(served) = timeout(CRASH, serve(stream, &handler, services, &first, bound)).await {
        served?;
    }
    shutdown.send_replace(ShutdownPhase::Cancelling);

    // The new owner, over the same stores.
    let (stream, next, _shutdown) =
        setup_timer_manager_with_store(timers, ShutdownPhase::Running, &telemetry).await?;
    let leaf = Leaf::new(script, None);
    let store = Crashing::new(queue.clone(), Crash::Never);
    let handler = reload(leaf, dedup.clone(), store, loader.clone())?;
    let manager = test_manager(raw.clone(), dedup, registry()?, segment, (), loader);
    let (_running, next_rx) = watch::channel(ShutdownPhase::Running);
    let services = Services {
        shutdown_rx: &next_rx,
        timer_manager: &next,
        state_manager: &manager,
    };
    timeout(CRASH, serve(stream, &handler, services, &next, bound))
        .await
        .map_err(|_| eyre!("the new owner stalled"))??;

    let stored = committed_json_value(&raw, StateKey::new(segment, key.clone()), COUNT).await?;
    let expected = model(&trace.entries);
    ensure!(
        stored == expected,
        "the count is {stored:?}, expected {expected:?}"
    );
    let left = queue.get_next_deferred_message(&key).await?;
    ensure!(left.is_none(), "the queue kept {left:?}");
    Ok(())
}

/// The count after every message processed once, in offset order: each
/// loaded message that succeeds adds its index.
fn model(entries: &[Entry]) -> Option<Value> {
    let counted: Vec<usize> = entries
        .iter()
        .enumerate()
        .filter(|(_, entry)| matches!(entry, Entry::Counts | Entry::Heals))
        .map(|(index, _)| index)
        .collect();
    (!counted.is_empty()).then(|| json!(counted))
}

/// The loader of the messages of `entries`, except the missing ones, and the
/// defer queue that holds each of them in offset order.
async fn seed(entries: &[Entry]) -> Result<(MemoryLoader<Value>, MemoryMessageDeferStore)> {
    let key = Key::from(KEY);
    let loader = MemoryLoader::<Value>::new();
    let queue = MemoryMessageDeferStore::new();
    for (index, entry) in entries.iter().enumerate() {
        let offset = Offset::try_from(index)?;
        if *entry != Entry::Missing {
            let (topic, partition) = (Topic::from(IDENTITY.topic), IDENTITY.partition);
            loader.store_message(topic, partition, offset, key.clone(), json!({}));
        }
        if index == 0 {
            queue.defer_first_message(&key, offset).await?;
        } else {
            queue.defer_additional_message(&key, offset).await?;
        }
    }
    Ok((loader, queue))
}

/// The reload stack over `leaf`, the dedup `store`, the defer `queue`, and
/// the `loader` of the deferred messages.
fn reload<D: DeduplicationStore>(
    leaf: Leaf,
    store: D,
    queue: Crashing,
    loader: MemoryLoader<Value>,
) -> Result<Reload<D>> {
    let (topic, partition) = (Topic::from(IDENTITY.topic), IDENTITY.partition);
    retry(MessageDeferHandler {
        handler: DeduplicationHandler {
            inner: adapt(leaf)?,
            store,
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

/// The dedup id of the message at `offset`, which has no event id.
fn id(offset: Offset) -> Uuid {
    let DedupIdentity {
        version,
        group_id,
        topic,
        partition,
    } = IDENTITY;
    dedup_uuid(
        version,
        group_id,
        topic,
        partition,
        KEY.as_bytes(),
        None,
        offset,
    )
}

/// Fires the retry timers of the key until none remains or the partition
/// shuts down. Fails after `bound` fires.
async fn serve<T, M>(
    stream: impl Stream<Item = PendingTimer<Adapter>>,
    handler: &T,
    services: Services<'_, Adapter, M>,
    timers: &TimerManager<Adapter>,
    bound: usize,
) -> Result<()>
where
    T: EventHandler<Payload = Value>,
    M: PartitionStateManager<Session: EventSession<Loader: MessageLoader<Payload = Value>>>,
{
    pin_mut!(stream);
    let key = Key::from(KEY);
    for _ in 0..bound {
        if *services.shutdown_rx.borrow() != ShutdownPhase::Running {
            return Ok(());
        }
        let scheduled = timers
            .scheduled_times(&key, TimerType::DeferredMessage)
            .await?;
        if scheduled.is_empty() {
            return Ok(());
        }
        let timer = stream.next().await.ok_or_eyre("the timer stream ended")?;
        let event = UncommittedEvent::Timer(timer);
        process_event(event, handler, services, IDENTITY, SpanRelation::default()).await;
    }
    bail!("the retry timers fired {bound} times and did not stop")
}
