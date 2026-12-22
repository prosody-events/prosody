//! A committed reload publishes once. Only a message has a dedup record.
//! Each timer owner reads the queue and the retry slot from the previous owner.

mod recovery;
mod state;
mod transfer;

use std::convert::Infallible;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use color_eyre::eyre::{OptionExt, Result, WrapErr, ensure};
use futures::{Stream, StreamExt};
use serde_json::{Value, json};
use tokio::select;
use tokio::sync::watch;
use tokio::time::timeout;
use tracing::Span;
use uuid::Uuid;

use super::super::IDENTITY;
use super::selected::{self, Decisions, Stall, check_log};
use super::{Adapter, Commit, GUARD, KEY, Plan, Publisher, SENDS, Shape, Shared, Tally, filter};
use crate::consumer::EventHandler;
use crate::consumer::message::UncommittedEvent;
use crate::consumer::middleware::deduplication::{
    DeduplicationStore, MemoryDeduplicationStore, dedup_uuid,
};
use crate::consumer::middleware::defer::DeferConfiguration;
use crate::consumer::middleware::defer::decider::AlwaysDefer;
use crate::consumer::middleware::defer::message::MessageDeferHandler;
use crate::consumer::middleware::defer::message::store::MessageDeferStore;
use crate::consumer::middleware::defer::message::store::memory::MemoryMessageDeferStore;
use crate::consumer::middleware::defer::timer::store::{
    MemoryTimerDeferStore, MemoryTimerDeferStoreProvider, TimerDeferStoreProvider,
};
use crate::consumer::middleware::defer::timer::{TimerDeferHandler, TimerDeferStore};
use crate::consumer::middleware::tests::test_support::faults::retry;
use crate::consumer::middleware::tests::test_support::paused;
use crate::consumer::partition::dispatch::process_event;
use crate::consumer::partition::{ShutdownPhase, Stop};
use crate::loader::{MemoryLoader, MessageLoader};
use crate::otel::SpanRelation;
use crate::record::timer_source;
use crate::state::TimerEventRef;
use crate::state::manager::PartitionStateManager;
use crate::state::memory::{MemoryCellStore, MemoryCells};
use crate::state::session::EventSession;
use crate::telemetry::Telemetry;
use crate::timers::store::memory::InMemoryTriggerStoreProvider;
use crate::timers::store::{Segment, TriggerStore, TriggerStoreProvider};
use crate::timers::test_support::{own_past_slabs, setup_timer_manager_with_store};
use crate::timers::{PendingTimer, TimerType, Trigger};
use crate::{Key, Topic};

/// Only the input topic selects the producer.
#[derive(Clone, Copy, Debug)]
enum Traffic {
    Ordinary,
    Commit,
    Empty,
    Selected(Option<Stall>),
}

/// The rows and observations that survive a restart.
struct Fixture {
    triggers: InMemoryTriggerStoreProvider,
    deferred: MemoryTimerDeferStoreProvider,
    store: Adapter,
    queue: MemoryTimerDeferStore,
    messages: MemoryMessageDeferStore,
    original: Trigger,
    wakeup: Trigger,
    raw: MemoryCellStore,
    cells: selected::Cells,
    decisions: Decisions,
    dedup: Counted,
    tally: Tally,
}

/// Count each read and write through the message filter, settlement and
/// recovery.
#[derive(Clone, Default)]
struct Counted {
    messages: MemoryDeduplicationStore,
    requests: Arc<AtomicUsize>,
}

impl DeduplicationStore for Counted {
    type Error = Infallible;

    async fn exists(&self, id: Uuid) -> Result<bool, Self::Error> {
        self.requests.fetch_add(1, Ordering::Relaxed);
        self.messages.exists(id).await
    }

    async fn insert(&self, id: Uuid) -> Result<(), Self::Error> {
        self.requests.fetch_add(1, Ordering::Relaxed);
        self.messages.insert(id).await
    }
}

/// A retry before the decision repeats the handler. A retry after the
/// decision skips it. Both publish once with the original source ID.
#[test]
fn a_reload_keeps_its_queue_entry_until_its_commit() -> Result<()> {
    for kind in [TimerType::DeferredMessage, TimerType::DeferredTimer] {
        for writes in [true, false] {
            for traffic in [
                Traffic::Ordinary,
                Traffic::Commit,
                Traffic::Empty,
                Traffic::Selected(None),
                Traffic::Selected(Some(Stall::Deciding)),
                Traffic::Selected(Some(Stall::Decided)),
                Traffic::Selected(Some(Stall::Clearing)),
                Traffic::Selected(Some(Stall::Cleared)),
            ] {
                let fixture = paused(Fixture::new(kind))?;
                fixture
                    .reload(writes, traffic)
                    .wrap_err_with(|| format!("{kind:?}, writes {writes}, {traffic:?}"))?;
            }
        }
    }
    Ok(())
}

impl Fixture {
    async fn new(kind: TimerType) -> Result<Self> {
        let triggers = InMemoryTriggerStoreProvider::new();
        let deferred = MemoryTimerDeferStoreProvider::new();
        let store = triggers.create_store(Segment::for_partition(
            IDENTITY.group_id,
            IDENTITY.topic.into(),
            IDENTITY.partition,
            300_u32.into(),
        ));
        let past = own_past_slabs(&store).await?;
        let key = Key::from(KEY);
        let original = Trigger::new(key.clone(), past, TimerType::Application, Span::current());
        let wakeup = Trigger::new(
            key.clone(),
            past.add_duration(1_u32.into())?,
            kind,
            Span::current(),
        );
        let queue = assign(&deferred);
        let messages = MemoryMessageDeferStore::new();
        if kind == TimerType::DeferredTimer {
            queue.defer_first_timer(&original).await?;
        } else {
            messages.defer_first_message(&key, 0).await?;
        }
        let raw = MemoryCellStore::new(MemoryCells::new());
        let cells = selected::cells(&raw, false)?;
        let tally = Tally::default();
        let decisions = Decisions::new(&cells, tally.decisions.clone()).await?;
        Ok(Self {
            triggers,
            deferred,
            store,
            queue,
            messages,
            original,
            wakeup,
            raw,
            cells,
            decisions,
            dedup: Counted::default(),
            tally,
        })
    }

    /// Each runtime owns a fresh scheduler and a fresh queue assignment.
    async fn start(
        &self,
    ) -> Result<(
        impl Stream<Item = PendingTimer<Adapter>> + use<>,
        Shared,
        watch::Sender<ShutdownPhase>,
    )> {
        self.start_with(assign(&self.deferred)).await
    }

    async fn start_with(
        &self,
        queue: MemoryTimerDeferStore,
    ) -> Result<(
        impl Stream<Item = PendingTimer<Adapter>> + use<>,
        Shared,
        watch::Sender<ShutdownPhase>,
    )> {
        let store = self
            .triggers
            .create_store(self.store.segment())
            .with_queue(queue);
        let (stream, timers, shutdown) =
            setup_timer_manager_with_store(store, ShutdownPhase::default(), &Telemetry::new())
                .await?;
        let shared = Shared {
            timers,
            shutdown_rx: shutdown.subscribe(),
            stop: Stop::new(IDENTITY.topic.into(), IDENTITY.partition),
        };
        Ok((stream, shared, shutdown))
    }

    fn reload(&self, writes: bool, traffic: Traffic) -> Result<()> {
        let (inputs, stall) = match traffic {
            Traffic::Ordinary => (Some(SENDS.into()), None),
            Traffic::Commit => (None, None),
            Traffic::Empty => (Some(IDENTITY.topic.into()), None),
            Traffic::Selected(stall) => (Some(IDENTITY.topic.into()), stall),
        };
        let tally = &self.tally;
        let publisher = Publisher {
            plan: Plan {
                at: usize::from(!matches!(traffic, Traffic::Commit)),
                commit: Commit::Whole,
                heals: 1,
                crash: false,
                overflows: false,
            },
            writes,
            reschedule: true,
            ids: Arc::from([]),
            shapes: if matches!(traffic, Traffic::Empty) {
                Arc::from([Shape::Zero])
            } else {
                Arc::from([])
            },
            dedup: self.dedup.messages.clone(),
            tally: tally.clone(),
        };
        let decisions = match stall {
            Some(stall) => self.decisions.stalling(stall, tally.crashed.clone()),
            None => self.decisions.clone(),
        };
        // End the runtime at each crash. No task from that owner can finish a
        // write.
        paused(async {
            let owner = selected::partition(
                &self.cells,
                self.dedup.clone(),
                self.store.segment_id(),
                &tally.broker,
                decisions,
                inputs,
            )?;
            let (stream, shared, _shutdown) = self.start().await?;
            shared.timers.schedule_trigger(self.wakeup.clone()).await?;
            let mut stream = pin!(stream);
            let event = self.fired(stream.as_mut()).await?;
            ensure!(
                identity(event.trigger()) == identity(&self.wakeup),
                "the first retry changed"
            );
            let crashed = self.dispatch(&publisher, event, &shared, &owner).await?;
            ensure!(
                crashed == stall.is_some() && !shared.stop.is_set(),
                "unexpected dispatch end"
            );
            Ok(())
        })?;

        let timer = self.wakeup.timer_type == TimerType::DeferredTimer;
        let prepared = if timer {
            paused(recovery::instruction(self, traffic, writes))?
        } else {
            None
        };
        if let Some(point) = stall {
            paused(recovery::check_crash(self, point))?;
            if point == Stall::Deciding && timer {
                paused(recovery::incomplete(self, &publisher))?;
            }
            if timer && point == Stall::Decided {
                paused(recovery::lose_reply(self))?;
            }
            if matches!(point, Stall::Decided | Stall::Clearing) {
                paused(recovery::interrupt(self))?;
            }
            paused(recovery::resume(self, &publisher, point))?;
        }

        self.verify(traffic, stall, prepared)
    }

    fn verify(&self, traffic: Traffic, stall: Option<Stall>, prepared: Option<i32>) -> Result<()> {
        let timer = self.wakeup.timer_type == TimerType::DeferredTimer;
        let tally = &self.tally;
        let source = if timer {
            timer_source(self.store.segment_id(), KEY, identity(&self.original))
        } else {
            dedup_uuid(
                IDENTITY.version,
                IDENTITY.group_id,
                IDENTITY.topic,
                IDENTITY.partition,
                KEY.as_bytes(),
                None,
                0,
            )
        };
        let calls = if stall == Some(Stall::Deciding) { 2 } else { 1 };
        let copies = usize::from(!matches!(traffic, Traffic::Empty));
        tally.check(1, |_| (calls, copies), |_| source)?;
        let transactional = matches!(traffic, Traffic::Selected(_));
        ensure!(
            tally.broker.commits() == usize::from(transactional),
            "the reload used the wrong producer for {traffic:?}"
        );
        if matches!(traffic, Traffic::Commit) {
            let seen = tally.seen.lock();
            ensure!(
                matches!(&seen[..], [commit] if commit.outcome == Ok(()) && commit.published.len() == 1 && commit.decisions.is_empty()),
                "the ordinary commit saw {seen:?}"
            );
        }
        check_log(&tally.decisions, &tally.broker)?;
        paused(async {
            ensure!(
                self.decisions.saved().await?.is_none(),
                "the final decision remains"
            );
            if timer {
                recovery::deliver(self, prepared.filter(|_| stall != Some(Stall::Deciding)))
                    .await?;
                ensure!(
                    self.dedup.requests.load(Ordering::Relaxed) == 0,
                    "timer used message deduplication"
                );
            } else {
                ensure!(
                    self.dedup.messages.exists(source).await?,
                    "missing dedup record for {source}"
                );
                ensure!(
                    self.messages.is_deferred(&self.wakeup.key).await?.is_none(),
                    "the committed message stayed in the queue"
                );
            }
            Ok(())
        })
    }

    async fn fired<S: Stream<Item = PendingTimer<Adapter>>>(
        &self,
        stream: S,
    ) -> Result<PendingTimer<Adapter>> {
        let pending = timeout(GUARD, pin!(stream).next())
            .await?
            .ok_or_eyre("the retry timer never fired")?;
        ensure!(
            pending.timer_type() == self.wakeup.timer_type,
            "unexpected timer type {:?}",
            pending.timer_type()
        );
        Ok(pending)
    }

    async fn dispatch<M>(
        &self,
        publisher: &Publisher,
        event: PendingTimer<Adapter>,
        shared: &Shared,
        manager: &M,
    ) -> Result<bool>
    where
        M: PartitionStateManager<Session: EventSession<Loader: MessageLoader<Payload = Value>>>,
    {
        let inner = filter(publisher.clone(), self.dedup.clone());
        if event.timer_type() == TimerType::DeferredTimer {
            let handler = retry(timer_handler(shared, inner)?)?;
            return dispatch(
                UncommittedEvent::Timer(event),
                &handler,
                shared,
                manager,
                &self.tally,
            )
            .await;
        }

        let (topic, partition) = (Topic::from(IDENTITY.topic), IDENTITY.partition);
        let loader = MemoryLoader::<Value>::new();
        loader.store_message(topic, partition, 0, self.wakeup.key.clone(), json!({}));
        let handler = retry(MessageDeferHandler {
            handler: inner,
            loader,
            store: self.messages.clone(),
            decider: AlwaysDefer,
            config: config()?,
            topic,
            partition,
            sender: Telemetry::new().partition_sender(topic, partition),
            source: Arc::from(IDENTITY.group_id),
            dedup_version: Arc::from(IDENTITY.version),
        })?;
        dispatch(
            UncommittedEvent::Timer(event),
            &handler,
            shared,
            manager,
            &self.tally,
        )
        .await
    }
}

fn assign(provider: &MemoryTimerDeferStoreProvider) -> MemoryTimerDeferStore {
    provider.create_store(IDENTITY.topic.into(), IDENTITY.partition, IDENTITY.group_id)
}

fn identity(trigger: &Trigger) -> TimerEventRef {
    TimerEventRef::new(trigger.timer_type, trigger.time, trigger.tag)
}

fn timer_handler<H>(
    shared: &Shared,
    handler: H,
) -> Result<TimerDeferHandler<H, MemoryTimerDeferStore, AlwaysDefer>> {
    let (topic, partition) = (Topic::from(IDENTITY.topic), IDENTITY.partition);
    Ok(TimerDeferHandler {
        handler,
        store: shared
            .timers
            .store()
            .queue()
            .ok_or_eyre("missing queue")?
            .clone(),
        decider: AlwaysDefer,
        config: config()?,
        topic,
        partition,
        sender: Telemetry::new().partition_sender(topic, partition),
        source: Arc::from(IDENTITY.group_id),
    })
}

async fn dispatch<H, M>(
    event: UncommittedEvent<Adapter, Value>,
    handler: &H,
    shared: &Shared,
    manager: &M,
    tally: &Tally,
) -> Result<bool>
where
    H: EventHandler<Payload = Value>,
    M: PartitionStateManager<Session: EventSession<Loader: MessageLoader<Payload = Value>>>,
{
    let services = shared.services(manager);
    let process = Box::pin(process_event(
        event,
        handler,
        services,
        IDENTITY,
        SpanRelation::default(),
    ));
    let crashed = async {
        select! {
            () = process => false,
            () = tally.crashed.notified() => true,
        }
    };
    Ok(timeout(GUARD, crashed).await?)
}

fn config() -> Result<DeferConfiguration> {
    Ok(DeferConfiguration::builder()
        .enabled(true)
        .base(Duration::from_secs(1))
        .max_delay(Duration::from_hours(1))
        .failure_threshold(0.9_f64)
        .build()?)
}
