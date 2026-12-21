//! The queue entry of a deferred message or timer, which a reload removes
//! only after its event commits.
//!
//! The reload runs the real defer handler outside the dedup filter, on a
//! partition that sends transactionally. A crash before the decision runs the
//! reload again. A crash after the decision lets recovery record the dedup id
//! of the reload, so the next retry skips the handler. In each case the event
//! publishes one copy of its record, and the commit hook empties the queue.
//!
//! A handler that writes keyed state leaves a stage whose evidence also
//! names the dedup id, and admission records it. A handler that writes no
//! keyed state leaves only the decision, so only recovery records the id.

use std::pin::{Pin, pin};
use std::sync::Arc;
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
use super::{Commit, Filter, GUARD, KEY, Plan, Publisher, Tally, filter};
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
use crate::consumer::middleware::defer::timer::TimerDeferStore;
use crate::consumer::middleware::defer::timer::handler::TimerDeferHandler;
use crate::consumer::middleware::defer::timer::store::memory::MemoryTimerDeferStore;
use crate::consumer::middleware::tests::test_support::faults::retry;
use crate::consumer::middleware::tests::test_support::paused;
use crate::consumer::partition::dispatch::{Services, process_event};
use crate::consumer::partition::{ShutdownPhase, Stop};
use crate::loader::{MemoryLoader, MessageLoader};
use crate::otel::SpanRelation;
use crate::record::timer_source;
use crate::state::TimerEventRef;
use crate::state::manager::PartitionStateManager;
use crate::state::memory::{MemoryCellStore, MemoryCells};
use crate::state::session::EventSession;
use crate::telemetry::Telemetry;
use crate::timers::datetime::CompactDateTime;
use crate::timers::store::TriggerStore;
use crate::timers::store::memory::memory_store;
use crate::timers::test_support::{own_past_slabs, setup_timer_manager_with_store, test_segment};
use crate::timers::{PendingTimer, TimerManager, TimerType, Trigger};
use crate::{Key, Topic};

/// A deferred message or timer reloads under each crash point of its
/// decision.
///
/// - With no crash, the handler runs once, and the commit hook empties the
///   queue.
/// - A crash before the decision aborts the Kafka transaction. The retry runs
///   the handler again, and that run commits.
/// - A crash after the decision lets recovery publish the record and record the
///   dedup id. The retry skips the handler, and its hook empties the queue.
///
/// Each case runs with a handler that writes keyed state, and with one that
/// writes none. Each publishes one copy of the record with the identity of
/// the reload, and records its dedup id. A timer handler schedules a
/// replacement at its own time. After a commit that runs the hook of that
/// handler, one timer stays at that time. A crash after the decision loses
/// the replacement, because the hook of that handler never runs.
#[test]
fn a_reload_keeps_its_queue_entry_until_its_commit() -> Result<()> {
    for timer in [false, true] {
        for writes in [true, false] {
            for stall in [None, Some(Stall::Deciding), Some(Stall::Decided)] {
                paused(reload(timer, writes, stall))
                    .wrap_err_with(|| format!("timer {timer}, writes {writes}, crash {stall:?}"))?;
            }
        }
    }
    Ok(())
}

/// What one reload fixture shares.
struct Fixture<S: TriggerStore> {
    key: Key,
    /// The time of the queued entry and of its retry timer.
    past: CompactDateTime,
    segment: Uuid,
    timers: TimerManager<S>,
    shutdown_rx: watch::Receiver<ShutdownPhase>,
    dedup: MemoryDeduplicationStore,
    tally: Tally,
}

async fn reload(timer: bool, writes: bool, stall: Option<Stall>) -> Result<()> {
    let store = memory_store(test_segment("deferred", 300_u32));
    let past = own_past_slabs(&store).await?;
    let (stream, timers, shutdown) =
        setup_timer_manager_with_store(store, ShutdownPhase::default(), &Telemetry::new()).await?;
    let stream = pin!(stream);
    let fixture = Fixture {
        key: Key::from(KEY),
        past,
        segment: Uuid::new_v4(),
        timers,
        shutdown_rx: shutdown.subscribe(),
        dedup: MemoryDeduplicationStore::new(),
        tally: Tally::default(),
    };
    let publisher = Publisher {
        // Event 0 never commits inside its call.
        plan: Plan {
            at: 1,
            commit: Commit::Whole,
            heals: 1,
            crash: false,
            overflows: false,
        },
        writes,
        ids: Arc::from([]),
        shapes: Arc::from([]),
        dedup: fixture.dedup.clone(),
        tally: fixture.tally.clone(),
    };
    let inner = filter(publisher, fixture.dedup.clone());
    if timer {
        fixture.reload_timer(inner, stall, stream).await?;
    } else {
        fixture.reload_message(inner, stall, stream).await?;
    }
    shutdown.send_replace(ShutdownPhase::Cancelling);
    Ok(())
}

impl<S: TriggerStore> Fixture<S> {
    /// Queues an application timer and reloads it through the timer defer
    /// handler over `inner`. Then checks that one timer stays at its time,
    /// unless a crash after the decision lost the replacement.
    async fn reload_timer<St>(
        &self,
        inner: Filter<MemoryDeduplicationStore>,
        stall: Option<Stall>,
        stream: Pin<&mut St>,
    ) -> Result<()>
    where
        St: Stream<Item = PendingTimer<S>>,
    {
        let (topic, partition) = (Topic::from(IDENTITY.topic), IDENTITY.partition);
        let queue = MemoryTimerDeferStore::new(SpanRelation::default());
        let stored = Trigger::new(
            self.key.clone(),
            self.past,
            TimerType::Application,
            Span::current(),
        );
        queue.defer_first_timer(&stored).await?;
        let handler = retry(TimerDeferHandler {
            handler: inner,
            store: queue.clone(),
            decider: AlwaysDefer,
            config: config()?,
            topic,
            partition,
            sender: Telemetry::new().partition_sender(topic, partition),
            source: Arc::from(IDENTITY.group_id),
        })?;
        let event = TimerEventRef::new(stored.timer_type, stored.time, stored.tag);
        let source = timer_source(self.segment, KEY, event);
        let queued = async || Ok(queue.is_deferred(&self.key).await?.is_some());
        self.run(
            &handler,
            TimerType::DeferredTimer,
            source,
            stall,
            stream,
            queued,
        )
        .await?;

        let replacement = (self.timers)
            .current_timer_tag(&self.key, self.past, TimerType::Application)
            .await?;
        ensure!(
            replacement.is_some() == (stall != Some(Stall::Decided)),
            "after a commit with {stall:?}, the timer manager holds {replacement:?} at the \
             reloaded time, so the hook lost or kept the replacement"
        );
        Ok(())
    }

    /// Queues a message and reloads it through the message defer handler
    /// over `inner`.
    async fn reload_message<St>(
        &self,
        inner: Filter<MemoryDeduplicationStore>,
        stall: Option<Stall>,
        stream: Pin<&mut St>,
    ) -> Result<()>
    where
        St: Stream<Item = PendingTimer<S>>,
    {
        let (topic, partition) = (Topic::from(IDENTITY.topic), IDENTITY.partition);
        let loader = MemoryLoader::<Value>::new();
        loader.store_message(topic, partition, 0, self.key.clone(), json!({}));
        let queue = MemoryMessageDeferStore::new();
        queue.defer_first_message(&self.key, 0).await?;
        let handler = retry(MessageDeferHandler {
            handler: inner,
            loader,
            store: queue.clone(),
            decider: AlwaysDefer,
            config: config()?,
            topic,
            partition,
            sender: Telemetry::new().partition_sender(topic, partition),
            source: Arc::from(IDENTITY.group_id),
            dedup_version: Arc::from(IDENTITY.version),
        })?;
        let source = dedup_uuid(
            IDENTITY.version,
            IDENTITY.group_id,
            IDENTITY.topic,
            IDENTITY.partition,
            KEY.as_bytes(),
            None,
            0,
        );
        let queued = async || Ok(queue.is_deferred(&self.key).await?.is_some());
        self.run(
            &handler,
            TimerType::DeferredMessage,
            source,
            stall,
            stream,
            queued,
        )
        .await
    }

    /// Fires the retry timer of type `retry` for the queued entry, and
    /// dispatches it to `handler`. With `stall`, the first owner stops at a
    /// decision write, and the next owner dispatches the next retry. Then
    /// checks the calls, the copies, the dedup record of `source`, and that
    /// `queued` reports an empty queue.
    async fn run<H, St>(
        &self,
        handler: &H,
        retry: TimerType,
        source: Uuid,
        stall: Option<Stall>,
        mut stream: Pin<&mut St>,
        queued: impl AsyncFn() -> Result<bool>,
    ) -> Result<()>
    where
        H: EventHandler<Payload = Value>,
        St: Stream<Item = PendingTimer<S>>,
    {
        let Self { tally, dedup, .. } = self;
        let trigger = Trigger::new(self.key.clone(), self.past, retry, Span::current());
        self.timers.schedule_trigger(trigger).await?;

        let raw = MemoryCellStore::new(MemoryCells::new());
        let cells = selected::cells(&raw, false)?;
        let decisions = Decisions::new(&cells, tally.decisions.clone()).await?;
        let first = match stall {
            Some(stall) => decisions.stalling(stall, tally.crashed.clone()),
            None => decisions.clone(),
        };
        let owner = selected::owner(&cells, dedup.clone(), self.segment, &tally.broker, first)?;
        let event = fired(stream.as_mut(), retry).await?;
        let crashed = self.dispatch(event, handler, &owner).await;
        ensure!(
            crashed == Some(stall.is_some()),
            "the first owner ended with {crashed:?}, expected a stop at {stall:?}"
        );
        ensure!(
            stall.is_none() || queued().await?,
            "the queue lost its entry before the event committed"
        );

        if stall.is_some() {
            let broker = tally.broker.restarted();
            broker.expire();
            let next = selected::owner(&cells, dedup.clone(), self.segment, &broker, decisions)?;
            let event = fired(stream, retry).await?;
            let ended = self.dispatch(event, handler, &next).await;
            ensure!(ended == Some(false), "the retry ended with {ended:?}");
        }

        let expected = if stall == Some(Stall::Deciding) { 2 } else { 1 };
        tally.check(1, |_| (expected, 1), |_| source)?;
        check_log(&tally.decisions, &tally.broker)?;
        ensure!(
            dedup.exists(source).await?,
            "the reload committed without its dedup record"
        );
        ensure!(
            !queued().await?,
            "the queue kept the entry of a committed reload"
        );
        Ok(())
    }

    /// Dispatches `event` to `handler` on the partition of `manager`. Returns
    /// whether the dispatch stopped at a crash point first, or `None` when
    /// the hang guard ended it.
    async fn dispatch<H, M>(&self, event: PendingTimer<S>, handler: &H, manager: &M) -> Option<bool>
    where
        H: EventHandler<Payload = Value>,
        M: PartitionStateManager<Session: EventSession<Loader: MessageLoader<Payload = Value>>>,
    {
        let services = Services {
            shutdown_rx: &self.shutdown_rx,
            timer_manager: &self.timers,
            state_manager: manager,
            stop: &Stop::new("test-topic".into(), 0),
        };
        let event = UncommittedEvent::Timer(event);
        let relation = SpanRelation::default();
        let process = Box::pin(process_event(event, handler, services, IDENTITY, relation));
        let crashed = async {
            select! {
                () = process => false,
                () = self.tally.crashed.notified() => true,
            }
        };
        timeout(GUARD, crashed).await.ok()
    }
}

/// The defer configuration of the fixtures.
fn config() -> Result<DeferConfiguration> {
    Ok(DeferConfiguration::builder()
        .enabled(true)
        .base(Duration::from_secs(1))
        .max_delay(Duration::from_hours(1))
        .failure_threshold(0.9_f64)
        .build()?)
}

/// The next timer that `stream` fires, which must have the type `retry`.
async fn fired<S, St>(mut stream: Pin<&mut St>, retry: TimerType) -> Result<PendingTimer<S>>
where
    S: TriggerStore,
    St: Stream<Item = PendingTimer<S>>,
{
    let next = timeout(GUARD, stream.next()).await?;
    let pending = next.ok_or_eyre("the retry timer never fired")?;
    ensure!(
        pending.timer_type() == retry,
        "a {:?} timer fired, expected the retry timer",
        pending.timer_type()
    );
    Ok(pending)
}
