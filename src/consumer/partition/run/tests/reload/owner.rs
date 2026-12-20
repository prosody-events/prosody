//! The first owner, which stops at its fault, and the new owner, which then
//! drains the queue over the same stores.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use color_eyre::eyre::{Result, ensure, eyre};
use serde_json::{Value, json};
use tokio::sync::watch;
use tokio::time::timeout;
use tracing::Span;
use uuid::Uuid;

use super::serve::{Watch, serve};
use super::store::{Crashing, CrashingDedup, Gate};
use super::{Census, Crash, Entry, KEY, REJECTIONS, ReloadTrace, model};
use crate::consumer::middleware::deduplication::{
    DeduplicationHandler, DeduplicationStore, MemoryDeduplicationStore,
};
use crate::consumer::middleware::defer::config::DeferConfiguration;
use crate::consumer::middleware::defer::decider::AlwaysDefer;
use crate::consumer::middleware::defer::message::handler::MessageDeferHandler;
use crate::consumer::middleware::defer::message::store::MessageDeferStore;
use crate::consumer::middleware::defer::message::store::memory::MemoryMessageDeferStore;
use crate::consumer::middleware::retry::RetryHandler;
use crate::consumer::middleware::tests::test_support::committed_json_value;
use crate::consumer::middleware::tests::test_support::faults::retry;
use crate::consumer::partition::ShutdownPhase;
use crate::consumer::partition::dispatch::Services;
use crate::consumer::partition::run::tests::{
    Adapted, Adapter, COUNT, IDENTITY, Leaf, adapt, registry,
};
use crate::loader::MemoryLoader;
use crate::state::StateKey;
use crate::state::manager::test_manager;
use crate::state::memory::{MemoryCellStore, MemoryCells};
use crate::state::tests::cell_suite::{FailingCellStore, Poison, PoisonHandle};
use crate::telemetry::Telemetry;
use crate::timers::datetime::CompactDateTime;
use crate::timers::store::memory::memory_store;
use crate::timers::test_support::{own_past_slabs, setup_timer_manager_with_store, test_segment};
use crate::timers::{TimerType, Trigger};
use crate::{Key, Offset, Topic};

/// The reload stack: retry, then the message defer layer over the dedup
/// filter and the leaf handler.
type ReloadStack<D> = RetryHandler<
    MessageDeferHandler<
        DeduplicationHandler<Adapted, D>,
        Crashing,
        MemoryLoader<Value>,
        AlwaysDefer,
    >,
>;

/// The longest time that one owner runs. Only a crash reaches it.
const CRASH: Duration = Duration::from_secs(600);

/// The evidence that the first owner reached its requested fault.
pub(super) struct Stop<'a> {
    requested: Crash,
    gate: &'a Gate,
    poison: &'a PoisonHandle,
    shutdown: &'a watch::Sender<ShutdownPhase>,
}

/// What the first owner left: its leaf, the steps that it passed, and its
/// fires when it finished.
struct First {
    leaf: Leaf,
    gate: Arc<Gate>,
    fires: Option<usize>,
}

/// The fires of the first owner, when it finished, and the offsets of the
/// rejected messages that it abandoned at its shutdown and never failed.
pub(super) struct Transfer {
    pub(super) fires: Option<usize>,
    pub(super) abandoned: Vec<i64>,
}

/// The stores that both owners share.
struct Stores {
    loader: MemoryLoader<Value>,
    queue: MemoryMessageDeferStore,
    cells: MemoryCellStore,
    dedup: MemoryDeduplicationStore,
    timers: Adapter,
    segment: Uuid,
}

impl Stop<'_> {
    /// Whether the first owner reached the requested fault. A stall reaches
    /// its step, a shutdown is sent by the leaf at its call, and a poison
    /// rejects a write.
    pub(super) fn reached(&self) -> bool {
        match self.requested {
            Crash::Never => false,
            Crash::Stall(..) => self.gate.stopped() == Some(self.requested),
            Crash::Shutdown(_) => *self.shutdown.borrow() != ShutdownPhase::Running,
            Crash::Stage | Crash::Promote => matches!(
                &*self.poison.lock(),
                Some(Poison::Limited(_, left)) if *left < REJECTIONS
            ),
        }
    }
}

impl Stores {
    /// Empty stores, except the loader with `permits` permits of the messages
    /// of `entries` that are not missing, and the defer queue that holds each
    /// of them in offset order.
    async fn seed(entries: &[Entry], permits: usize) -> Result<Self> {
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
        let timers = memory_store(test_segment("reload", 300_u32));
        own_past_slabs(&timers).await?;
        Ok(Self {
            loader,
            queue,
            cells: MemoryCellStore::new(MemoryCells::new()),
            dedup: MemoryDeduplicationStore::new(),
            timers,
            segment: Uuid::new_v4(),
        })
    }
}

/// What a clean first owner of `trace` reaches, over fresh stores.
pub(super) async fn census(trace: &ReloadTrace) -> Result<Census> {
    let stores = Stores::seed(&trace.entries, trace.permits).await?;
    let clean = first(trace, &stores, Crash::Never, Crash::Never).await?;
    let commits = clean.leaf.commits.lock().len();
    Ok(Census {
        gate: clean.gate,
        calls: clean.leaf.calls.load(Ordering::SeqCst),
        writes: commits > 0,
    })
}

/// Runs the first owner of `trace` over `stores`, with the `injected` crash,
/// until it finishes or stalls. Checks each fire before the `requested` fault,
/// and checks that the owner reached that fault. An owner with a fault other
/// than a shutdown never finishes.
async fn first(
    trace: &ReloadTrace,
    stores: &Stores,
    requested: Crash,
    injected: Crash,
) -> Result<First> {
    let poison = PoisonHandle::default();
    let cells = FailingCellStore::with_handle(stores.cells.clone(), poison.clone());
    cells.set_poison(Some(injected.poison(trace.flaky)?));
    let gate = Gate::new(injected);
    let dedup = CrashingDedup {
        inner: stores.dedup.clone(),
        gate: gate.clone(),
    };
    let queue = Crashing {
        inner: stores.queue.clone(),
        gate: gate.clone(),
    };

    let telemetry = Telemetry::new();
    let events = telemetry.subscribe();
    let (stream, timers, shutdown) =
        setup_timer_manager_with_store(stores.timers.clone(), ShutdownPhase::Running, &telemetry)
            .await?;
    let shutdown = Arc::new(shutdown);
    let leaf = Leaf::new(trace.script(), injected.signal(&shutdown));
    let handler = reload(
        leaf.clone(),
        dedup.clone(),
        queue,
        stores.loader.clone(),
        &telemetry,
    )?;
    let loader = stores.loader.clone();
    let manager = test_manager(cells, dedup, registry()?, stores.segment, (), loader);
    let fire = Trigger::new(
        Key::from(KEY),
        CompactDateTime::now()?,
        TimerType::DeferredMessage,
        Span::current(),
    );
    timers.schedule_trigger(fire).await?;

    let stop = Stop {
        requested,
        gate: &gate,
        poison: &poison,
        shutdown: &shutdown,
    };
    let watch = Watch {
        queue: &stores.queue,
        events,
        leaf: &leaf,
        entries: &trace.entries,
        stop: Some(&stop),
    };
    let shutdown_rx = shutdown.subscribe();
    let services = Services {
        shutdown_rx: &shutdown_rx,
        timer_manager: &timers,
        state_manager: &manager,
    };
    let limits = (trace.bound(), trace.limit);
    let served = serve(stream, &handler, services, &timers, limits, Some(watch));
    let fires = match Box::pin(timeout(CRASH, served)).await {
        Ok(fires) => Some(fires?),
        Err(_) => None,
    };

    let reached = stop.reached();
    let finishes = matches!(requested, Crash::Never | Crash::Shutdown(_));
    ensure!(
        reached == (requested != Crash::Never) && fires.is_some() == finishes,
        "the first owner reached {requested:?}: {reached}, and it finished: {fires:?}"
    );
    shutdown.send_replace(ShutdownPhase::Cancelling);
    Ok(First { leaf, gate, fires })
}

/// Runs the first owner of `trace` with the `injected` crash, and requires
/// the `requested` fault. Then a new owner drains the queue over the same
/// stores. Checks the property of
/// [`prop_crashed_reload_applies_each_message_once`].
pub(super) async fn transfer(
    trace: &ReloadTrace,
    requested: Crash,
    injected: Crash,
) -> Result<Transfer> {
    let key = Key::from(KEY);
    let stores = Stores::seed(&trace.entries, trace.permits).await?;
    let first = first(trace, &stores, requested, injected).await?;

    // The new owner, over the same stores.
    let telemetry = Telemetry::new();
    let events = telemetry.subscribe();
    let (stream, timers, _shutdown) =
        setup_timer_manager_with_store(stores.timers.clone(), ShutdownPhase::Running, &telemetry)
            .await?;
    let leaf = Leaf::new(trace.script(), None);
    let queue = Crashing {
        inner: stores.queue.clone(),
        gate: Gate::new(Crash::Never),
    };
    let watch = Watch {
        queue: &stores.queue,
        events,
        leaf: &leaf,
        entries: &trace.entries,
        stop: None,
    };
    let (loader, dedup) = (stores.loader.clone(), stores.dedup.clone());
    let handler = reload(
        leaf.clone(),
        dedup.clone(),
        queue,
        loader.clone(),
        &telemetry,
    )?;
    let manager = test_manager(
        stores.cells.clone(),
        dedup,
        registry()?,
        stores.segment,
        (),
        loader,
    );
    let (_running, running) = watch::channel(ShutdownPhase::Running);
    let services = Services {
        shutdown_rx: &running,
        timer_manager: &timers,
        state_manager: &manager,
    };
    let limits = (trace.bound(), trace.limit);
    let served = serve(stream, &handler, services, &timers, limits, Some(watch));
    Box::pin(timeout(CRASH, served))
        .await
        .map_err(|_| eyre!("the new owner stalled"))??;

    let state = StateKey::new(stores.segment, key.clone());
    let count = committed_json_value(&stores.cells, state, COUNT).await?;
    let expected = model(&trace.entries);
    ensure!(
        count == expected,
        "the count is {count:?}, expected {expected:?}"
    );
    let left = stores.queue.get_next_deferred_message(&key).await?;
    ensure!(left.is_none(), "the queue kept {left:?}");
    let permits = stores.loader.available_permits();
    ensure!(
        permits == trace.permits,
        "only {permits} loader permits are back"
    );

    let rejected = |offset: &Option<i64>| {
        let index = offset.and_then(|offset| usize::try_from(offset).ok());
        index.and_then(|index| trace.entries.get(index)) == Some(&Entry::Rejects)
    };
    let mut failed = first.leaf.failed.lock().clone();
    failed.extend(leaf.failed.lock().iter());
    failed.sort_unstable();
    ensure!(
        failed.iter().all(rejected) && failed.windows(2).all(|pair| pair[0] != pair[1]),
        "the commit hooks got the failures of {failed:?}"
    );

    let abandoned: Vec<i64> = match requested {
        Crash::Shutdown(_) => {
            let failed = first.leaf.failed.lock();
            let abandoned = first.leaf.abandoned.lock();
            let unfailed = abandoned.iter().filter(|offset| !failed.contains(offset));
            unfailed
                .filter(|offset| rejected(offset))
                .flatten()
                .copied()
                .collect()
        }
        _ => Vec::new(),
    };
    let next = leaf.failed.lock();
    ensure!(
        abandoned.iter().all(|&offset| next.contains(&Some(offset))),
        "the shutdown abandoned the calls of {abandoned:?}, and the new owner failed {next:?}"
    );
    Ok(Transfer {
        fires: first.fires,
        abandoned,
    })
}

/// The reload stack over `leaf`, the dedup `store`, the defer `queue`, and
/// the `loader` of the deferred messages. It emits to `telemetry`.
fn reload<D: DeduplicationStore>(
    leaf: Leaf,
    store: D,
    queue: Crashing,
    loader: MemoryLoader<Value>,
    telemetry: &Telemetry,
) -> Result<ReloadStack<D>> {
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
