//! A crash at any point of a deferred reload or a reload run loses no message
//! and applies none twice.
//!
//! The first owner fires the retry timer of one key until its defer queue
//! drains. A run limit of 1 processes each fire as a single reload, and a
//! larger limit processes it as reload runs. One store step can stall, and
//! then the owner's future drops, as at a crash. A stage write can stall in
//! the same way. The leaf can also start the shutdown of the partition. Then a
//! new owner takes the same cells, the same dedup records, the same defer
//! queue, and the same timer rows, and fires the timers until none remains.

use std::sync::Arc;
use std::time::Duration;

use color_eyre::eyre::{OptionExt, Result, bail, ensure, eyre};
use futures::{Stream, StreamExt, pin_mut};
use quickcheck::{Arbitrary, Gen, QuickCheck};
use serde_json::{Value, json};
use tokio::sync::broadcast::Receiver;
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
use crate::consumer::middleware::defer::message::store::MessageDeferStore;
use crate::consumer::middleware::defer::message::store::memory::MemoryMessageDeferStore;
use crate::consumer::middleware::retry::RetryHandler;
use crate::consumer::middleware::run::FireHandler;
use crate::consumer::middleware::tests::test_support::faults::retry;
use crate::consumer::middleware::tests::test_support::{committed_json_value, paused};
use crate::consumer::partition::ShutdownPhase;
use crate::consumer::partition::dispatch::{Services, process_event};
use crate::consumer::partition::fire::process_fire;
use crate::error::{ErrorCategory, RetryAlert};
use crate::loader::{MemoryLoader, MessageLoader};
use crate::otel::SpanRelation;
use crate::state::manager::{PartitionStateManager, test_manager};
use crate::state::memory::{MemoryCellStore, MemoryCells};
use crate::state::session::EventSession;
use crate::state::tests::cell_suite::{FailingCellStore, Poison};
use crate::state::{StateKey, StateName};
use crate::telemetry::Telemetry;
use crate::telemetry::event::{Data, TelemetryEvent, TimerEventType};
use crate::timers::datetime::CompactDateTime;
use crate::timers::store::memory::memory_store;
use crate::timers::test_support::{own_past_slabs, setup_timer_manager_with_store, test_segment};
use crate::timers::{PendingTimer, TimerManager, TimerType, Trigger};
use crate::{Key, Offset, Topic};
use store::Crashing;

mod store;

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
    /// The read of the offsets of a run after its head stalls, after the
    /// head loads.
    Slice(usize),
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
/// stops, and how many promotes of the count fail `Transient` first. A fire
/// runs at most `limit` calls, and the loader has `permits` permits.
#[derive(Clone, Debug)]
struct ReloadTrace {
    entries: Vec<Entry>,
    crash: Crash,
    flaky: u8,
    limit: usize,
    permits: usize,
}

impl Entry {
    /// What the leaf does at the call of this entry's message.
    fn step(self) -> Step {
        match self {
            Self::Counts | Self::Missing => Step::Count,
            Self::Heals => Step::Heals(2),
            Self::Rejects => Step::Permanent,
        }
    }
}

impl ReloadTrace {
    /// The dedup id whose record stalls, or the nil id.
    fn blocked(&self) -> Result<Uuid> {
        Ok(match self.crash {
            Crash::Record(index) => id(Offset::try_from(index)?),
            _ => Uuid::nil(),
        })
    }

    /// The signal of the leaf that starts the shutdown of the partition.
    fn signal(&self, shutdown: &Arc<watch::Sender<ShutdownPhase>>) -> Option<Signal> {
        let Crash::Shutdown(at) = self.crash else {
            return None;
        };
        Some(Signal {
            at,
            phase: ShutdownPhase::Cancelling,
            shutdown: shutdown.clone(),
        })
    }

    /// The fault of the count collection: the crash of a stage or a promote,
    /// or else `flaky` transient promote failures.
    fn poison(&self) -> Result<Poison> {
        let count = StateName::try_new(COUNT)?;
        Ok(match self.crash {
            Crash::Stage => Poison::WriteProvisional(count, ErrorCategory::Terminal),
            Crash::Promote => Poison::Collection(count, ErrorCategory::Terminal),
            _ => {
                let flaky = Poison::Collection(count, ErrorCategory::Transient);
                Poison::Limited(Box::new(flaky), self.flaky.into())
            }
        })
    }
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
        let crash = match u8::arbitrary(g) % 8 {
            0 => Crash::Never,
            1 => Crash::Read(at),
            2 => Crash::Slice(at),
            3 => Crash::Stage,
            4 => Crash::Promote,
            5 => Crash::Record(at % entries.len()),
            6 => Crash::Remove {
                at,
                after: bool::arbitrary(g),
            },
            _ => Crash::Shutdown(at),
        };
        Self {
            entries,
            crash,
            flaky: u8::arbitrary(g) % 3,
            limit: usize::arbitrary(g) % 5 + 1,
            permits: *g.choose(&[1, 2, 1000]).unwrap_or(&1000),
        }
    }

    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        let trace = self.clone();
        Box::new(
            self.entries
                .shrink()
                .filter(|entries| !entries.is_empty())
                .map(move |entries| Self {
                    entries,
                    ..trace.clone()
                }),
        )
    }
}

/// After the new owner, the count lists each loaded message that succeeds,
/// once and in offset order. No queue entry and no retry timer remain, and
/// every loader permit is back. Each firing of the new owner emits one
/// dispatch event and one result event. This holds for a crash at each step
/// of a reload or a reload run: before the read of the head, before the read
/// of the run's later offsets, during the stage, between the retry timer and
/// the promote, between the promote and the dedup record, before the removal,
/// and between the removal and the timer clear. It holds for a shutdown during
/// any call too.
#[test]
fn prop_crashed_reload_applies_each_message_once() {
    QuickCheck::new().quickcheck((|trace| paused(crash(trace))) as fn(ReloadTrace) -> Result<()>);
}

async fn crash(trace: ReloadTrace) -> Result<()> {
    let key = Key::from(KEY);
    let steps: Vec<Step> = trace.entries.iter().copied().map(Entry::step).collect();
    let script = Arc::new(Script::one_key(&steps, 1));
    let (loader, queue) = seed(&trace.entries, trace.permits).await?;

    let raw = MemoryCellStore::new(MemoryCells::new());
    let cell = FailingCellStore::with_handle(raw.clone(), Arc::default());
    cell.set_poison(Some(trace.poison()?));
    let dedup = MemoryDeduplicationStore::new();
    let stalled = Stalled {
        inner: dedup.clone(),
        blocked: trace.blocked()?,
    };
    let segment = Uuid::new_v4();
    let timers = memory_store(test_segment("reload", 300_u32));
    own_past_slabs(&timers).await?;

    // The first owner, which can crash.
    let telemetry = Telemetry::new();
    let (stream, first, shutdown) =
        setup_timer_manager_with_store(timers.clone(), ShutdownPhase::Running, &telemetry).await?;
    let shutdown = Arc::new(shutdown);
    let leaf = Leaf::new(script.clone(), trace.signal(&shutdown));
    let store = Crashing::new(queue.clone(), trace.crash);
    let handler = reload(leaf, stalled.clone(), store, loader.clone(), &telemetry)?;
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
    let serve_first = serve(
        stream,
        &handler,
        services,
        &first,
        (bound, trace.limit),
        None,
    );
    if let Ok(served) = Box::pin(timeout(CRASH, serve_first)).await {
        served?;
    }
    shutdown.send_replace(ShutdownPhase::Cancelling);

    // The new owner, over the same stores.
    let (stream, next, _shutdown) =
        setup_timer_manager_with_store(timers, ShutdownPhase::Running, &telemetry).await?;
    let leaf = Leaf::new(script, None);
    let store = Crashing::new(queue.clone(), Crash::Never);
    let events = Telemetry::new();
    let mut fired = events.subscribe();
    let handler = reload(leaf, dedup.clone(), store, loader.clone(), &events)?;
    let manager = test_manager(raw.clone(), dedup, registry()?, segment, (), loader.clone());
    let (_running, next_rx) = watch::channel(ShutdownPhase::Running);
    let services = Services {
        shutdown_rx: &next_rx,
        timer_manager: &next,
        state_manager: &manager,
    };
    let serve_next = serve(
        stream,
        &handler,
        services,
        &next,
        (bound, trace.limit),
        Some(&queue),
    );
    Box::pin(timeout(CRASH, serve_next))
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
    let permits = loader.available_permits();
    ensure!(
        permits == trace.permits,
        "only {permits} loader permits are back"
    );
    one_result_per_dispatch(&mut fired)
}

/// Checks that `events` holds one timer result event for each timer dispatch
/// event.
fn one_result_per_dispatch(events: &mut Receiver<TelemetryEvent>) -> Result<()> {
    let (mut dispatched, mut resolved) = (0_usize, 0_usize);
    while let Ok(event) = events.try_recv() {
        if let Data::Timer(timer) = &*event.data {
            match timer.event_type {
                TimerEventType::Dispatched { .. } => dispatched += 1,
                TimerEventType::Succeeded { .. } | TimerEventType::Failed { .. } => resolved += 1,
                TimerEventType::Scheduled | TimerEventType::Cancelled => {}
            }
        }
    }
    ensure!(
        dispatched == resolved,
        "the firings emitted {dispatched} dispatch events and {resolved} result events"
    );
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

/// The loader with `permits` permits of the messages of `entries`, except the
/// missing ones, and the defer queue that holds each of them in offset order.
async fn seed(
    entries: &[Entry],
    permits: usize,
) -> Result<(MemoryLoader<Value>, MemoryMessageDeferStore)> {
    let key = Key::from(KEY);
    let loader = MemoryLoader::<Value>::with_capacity(permits);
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
/// the `loader` of the deferred messages. It emits to `telemetry`.
fn reload<D: DeduplicationStore>(
    leaf: Leaf,
    store: D,
    queue: Crashing,
    loader: MemoryLoader<Value>,
    telemetry: &Telemetry,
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
        sender: telemetry.partition_sender(topic, partition),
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
/// shuts down. A `limit` of 1 dispatches each fire as a single reload, and a
/// larger one as reload runs. Fails after `bound` fires.
///
/// With a `progress` queue, each fire after the first must complete the head
/// or raise its retry count. The first fire is exempt, because the first
/// admission of a new owner can retire its trigger.
async fn serve<T, M>(
    stream: impl Stream<Item = PendingTimer<Adapter>>,
    handler: &T,
    services: Services<'_, Adapter, M>,
    timers: &TimerManager<Adapter>,
    (bound, limit): (usize, usize),
    progress: Option<&MemoryMessageDeferStore>,
) -> Result<()>
where
    T: FireHandler<Payload = Value> + EventHandler<Payload = Value>,
    M: PartitionStateManager<Session: EventSession<Loader: MessageLoader<Payload = Value>>>,
{
    pin_mut!(stream);
    let key = Key::from(KEY);
    let alert = RetryAlert::default();
    for fire in 0..bound {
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
        let head = match progress {
            Some(queue) => queue.get_next_deferred_message(&key).await?,
            None => None,
        };
        let spans = SpanRelation::default();
        if limit > 1 {
            process_fire(timer, limit, handler, services, spans, &alert).await;
        } else {
            let event = UncommittedEvent::Timer(timer);
            process_event(event, handler, services, IDENTITY, spans).await;
        }
        if let (Some(queue), Some(before), true) = (progress, head, fire > 0) {
            let after = queue.get_next_deferred_message(&key).await?;
            ensure!(
                after.is_none_or(|after| after > before),
                "a fire left the head at {after:?}, from {before:?}"
            );
        }
    }
    bail!("the retry timers fired {bound} times and did not stop")
}
