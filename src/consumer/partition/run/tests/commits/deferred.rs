//! A deferred delivery stays eligible until commit. After a crash, the
//! next owner recovers transactional sends before it retries the queue.
//! The original source ID suppresses a second call. A timer that the
//! handler requested at the same time has its own ID and remains eligible.

use std::cell::Cell;
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::time::Duration;

use color_eyre::eyre::{OptionExt, Result, WrapErr, ensure};
use futures::{Stream, StreamExt};
use parking_lot::Mutex;
use serde_json::{Value, json};
use tokio::select;
use tokio::sync::watch;
use tokio::time::timeout;
use tracing::Span;
use uuid::Uuid;

use super::super::IDENTITY;
use super::selected::{self, Decisions, Stall, check_log};
use super::{Commit, Filter, GUARD, KEY, Plan, Publisher, SENDS, Shape, Tally, filter};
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
use crate::consumer::middleware::defer::timer::store::Successor;
use crate::consumer::middleware::defer::timer::store::memory::MemoryTimerDeferStore;
use crate::consumer::middleware::tests::test_support::faults::retry;
use crate::consumer::middleware::tests::test_support::paused;
use crate::consumer::partition::dispatch::{Services, process_event};
use crate::consumer::partition::{ShutdownPhase, Stop};
use crate::error::ErrorCategory;
use crate::loader::{MemoryLoader, MessageLoader};
use crate::otel::SpanRelation;
use crate::record::timer_source;
use crate::state::TimerEventRef;
use crate::state::manager::PartitionStateManager;
use crate::state::memory::{MemoryCellStore, MemoryCells};
use crate::state::session::EventSession;
use crate::state::tests::cell_suite::{FailingCellStore, Poison};
use crate::telemetry::Telemetry;
use crate::timers::datetime::CompactDateTime;
use crate::timers::store::TriggerStore;
use crate::timers::store::memory::memory_store;
use crate::timers::test_support::{own_past_slabs, setup_timer_manager_with_store, test_segment};
use crate::timers::{PendingTimer, TimerManager, TimerType, Trigger};
use crate::{Key, Topic};

/// Each reload sends through the producer of its input partition.
/// Selecting only the output topic must leave the send ordinary.
#[derive(Clone, Copy, Debug)]
enum Traffic {
    Ordinary,
    Commit,
    Empty,
    Selected(Option<Stall>),
}

/// A retry after the decision skips the committed handler. A retry
/// before the decision repeats it. Both publish one copy with the
/// original source ID.
#[test]
fn a_reload_keeps_its_queue_entry_until_its_commit() -> Result<()> {
    for timer in [false, true] {
        for writes in [true, false] {
            for traffic in [
                Traffic::Ordinary,
                Traffic::Commit,
                Traffic::Empty,
                Traffic::Selected(None),
                Traffic::Selected(Some(Stall::Deciding)),
                Traffic::Selected(Some(Stall::Decided)),
                Traffic::Selected(Some(Stall::Cleared)),
            ] {
                paused(reload(timer, writes, traffic))
                    .wrap_err_with(|| format!("timer {timer}, writes {writes}, {traffic:?}"))?;
            }
        }
    }
    Ok(())
}

/// What one reload fixture shares.
struct Fixture<S: TriggerStore> {
    traffic: Traffic,
    key: Key,
    /// The time of the queued entry and of its retry timer.
    past: CompactDateTime,
    segment: Uuid,
    timers: TimerManager<S>,
    shutdown_rx: watch::Receiver<ShutdownPhase>,
    dedup: MemoryDeduplicationStore,
    tally: Tally,
}

async fn reload(timer: bool, writes: bool, traffic: Traffic) -> Result<()> {
    let store = memory_store(test_segment("deferred", 300_u32));
    let past = own_past_slabs(&store).await?;
    let (stream, timers, shutdown) =
        setup_timer_manager_with_store(store, ShutdownPhase::default(), &Telemetry::new()).await?;
    let stream = pin!(stream);
    let fixture = Fixture {
        traffic,
        key: Key::from(KEY),
        past,
        segment: Uuid::new_v4(),
        timers,
        shutdown_rx: shutdown.subscribe(),
        dedup: MemoryDeduplicationStore::new(),
        tally: Tally::default(),
    };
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
        dedup: fixture.dedup.clone(),
        tally: fixture.tally.clone(),
    };
    let inner = filter(publisher, fixture.dedup.clone());
    if timer {
        fixture.reload_timer(inner, stream).await?;
    } else {
        fixture.reload_message(inner, stream).await?;
    }
    shutdown.send_replace(ShutdownPhase::Cancelling);
    Ok(())
}

impl<S: TriggerStore> Fixture<S> {
    /// The commit replaces the original delivery in place. A second
    /// completion of the old tag must leave the successor intact.
    async fn reload_timer<St>(
        &self,
        inner: Filter<MemoryDeduplicationStore>,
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
        let prepared = Cell::new(None);
        let original = async || {
            let (current, _, successor) = queue
                .get_next_deferred_timer(&self.key)
                .await?
                .ok_or_eyre("the deferred timer vanished")?;
            if current.tag != stored.tag {
                return Ok(false);
            }
            let next = successor
                .replacement()
                .ok_or_eyre("the decision has no stored successor")?;
            ensure!(next.tag != current.tag, "a successor reused the source tag");
            if let Some(tag) = prepared.replace(Some(next.tag)) {
                ensure!(tag == next.tag, "recovery changed the successor tag");
            }
            Ok(true)
        };
        self.run(&handler, TimerType::DeferredTimer, source, stream, original)
            .await?;

        let successor = async || {
            let (current, retries, next) = queue
                .get_next_deferred_timer(&self.key)
                .await?
                .ok_or_eyre("the committed timer lost its successor")?;
            ensure!(
                current.time == self.past
                    && current.tag != stored.tag
                    && retries == 0
                    && matches!(next, Successor::Empty),
                "the successor has the wrong identity, retry count or pending request"
            );
            Ok::<_, color_eyre::Report>(current.tag)
        };
        let tag = successor().await?;
        if matches!(
            self.traffic,
            Traffic::Selected(Some(Stall::Decided | Stall::Cleared))
        ) {
            ensure!(
                Some(tag) == prepared.get(),
                "the owner replaced the decided successor"
            );
        }
        queue
            .complete_retry_success(&self.key, self.past, stored.tag)
            .await?;
        ensure!(
            successor().await? == tag,
            "a stale completion changed the successor"
        );
        ensure!(
            queue.deferred_times(&self.key).await? == [self.past]
                && self
                    .timers
                    .current_timer_tag(&self.key, self.past, TimerType::Application)
                    .await?
                    .is_none(),
            "the queue and timer manager must hold one delivery between them"
        );
        Ok(())
    }

    /// Queues a message and reloads it through the message defer handler
    /// over `inner`.
    async fn reload_message<St>(
        &self,
        inner: Filter<MemoryDeduplicationStore>,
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
        self.run(&handler, TimerType::DeferredMessage, source, stream, queued)
            .await
    }

    /// Check that a crash leaves the original queue entry until
    /// completion. A second crash interrupts recovery at its final write.
    async fn run<H, St>(
        &self,
        handler: &H,
        retry: TimerType,
        source: Uuid,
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
        let (inputs, stall) = match self.traffic {
            Traffic::Ordinary => (Some(SENDS.into()), None),
            Traffic::Commit => (None, None),
            Traffic::Empty => (Some(IDENTITY.topic.into()), None),
            Traffic::Selected(stall) => (Some(IDENTITY.topic.into()), stall),
        };
        let first = match stall {
            Some(stall) => decisions.stalling(stall, tally.crashed.clone()),
            None => decisions.clone(),
        };
        let owner = selected::partition(
            &cells,
            dedup.clone(),
            self.segment,
            &tally.broker,
            first,
            inputs,
        )?;
        let event = fired(stream.as_mut(), retry).await?;
        let stop = Stop::new(IDENTITY.topic.into(), IDENTITY.partition);
        let crashed = self.dispatch(event, handler, &owner, &stop).await?;
        ensure!(
            crashed == stall.is_some(),
            "the first owner ended with {crashed:?}, expected a stop at {stall:?}"
        );
        ensure!(
            stall.is_none() || queued().await?,
            "the queue lost its entry before the event committed"
        );

        if stall.is_some() {
            let broker = tally.broker.restarted();
            broker.expire();
            if retry == TimerType::DeferredTimer && stall == Some(Stall::Deciding) {
                let poison = Poison::MarkerRead(ErrorCategory::Permanent);
                let failing =
                    FailingCellStore::with_handle(raw.clone(), Arc::new(Mutex::new(Some(poison))));
                let incomplete = selected::Cells::new(failing);
                let blocked = selected::owner(
                    &incomplete,
                    dedup.clone(),
                    self.segment,
                    &broker,
                    decisions.clone(),
                )?;
                let event = fired(stream.as_mut(), retry).await?;
                let retry = event.trigger().clone();
                self.dispatch(event, handler, &blocked, &stop).await?;
                ensure!(
                    stop.is_set() && incomplete.marker_reads() > 0,
                    "incomplete admission did not stop the owner"
                );
                ensure!(
                    queued().await?,
                    "incomplete admission changed the waiting delivery"
                );
                // The abort removes the delivery from this scheduler.
                // Reload the same durable tag as a new owner would.
                ensure!(
                    self.timers
                        .current_timer_tag(&self.key, retry.time, retry.timer_type)
                        .await?
                        == Some(retry.tag),
                    "incomplete admission lost the durable retry"
                );
                self.timers.schedule_trigger(retry).await?;
            }
            if matches!(stall, Some(Stall::Decided | Stall::Cleared)) {
                let partial = selected::owner(
                    &cells,
                    dedup.clone(),
                    self.segment,
                    &broker,
                    decisions.stalling(Stall::Cleared, tally.crashed.clone()),
                )?;
                let interrupted = async {
                    select! {
                        () = tally.crashed.notified() => true,
                        _ = partial.recover(&self.timers) => false,
                    }
                };
                ensure!(
                    timeout(GUARD, interrupted).await?,
                    "recovery missed its crash point"
                );
                ensure!(
                    queued().await?,
                    "the queue retired the entry during recovery"
                );
            }
            let broker = broker.restarted();
            broker.expire();
            let next = selected::owner(&cells, dedup.clone(), self.segment, &broker, decisions)?;
            let event = fired(stream, retry).await?;
            let stop = Stop::new(IDENTITY.topic.into(), IDENTITY.partition);
            let ended = self.dispatch(event, handler, &next, &stop).await?;
            ensure!(!ended, "the retry stopped before completion");
        }

        let expected = if stall == Some(Stall::Deciding) { 2 } else { 1 };
        let copies = usize::from(!matches!(self.traffic, Traffic::Empty));
        tally.check(1, |_| (expected, copies), |_| source)?;
        let transactional = matches!(self.traffic, Traffic::Selected(_));
        ensure!(
            tally.broker.commits() == usize::from(transactional),
            "the reload used the wrong producer for {:?}",
            self.traffic
        );
        if matches!(self.traffic, Traffic::Commit) {
            let seen = tally.seen.lock();
            ensure!(
                matches!(&seen[..], [commit] if commit.outcome == Ok(()) && commit.published.len() == 1 && commit.decisions.is_empty()),
                "the ordinary commit saw {seen:?}"
            );
        }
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
    /// whether the dispatch stopped at a crash point.
    async fn dispatch<H, M>(
        &self,
        event: PendingTimer<S>,
        handler: &H,
        manager: &M,
        stop: &Stop,
    ) -> Result<bool>
    where
        H: EventHandler<Payload = Value>,
        M: PartitionStateManager<Session: EventSession<Loader: MessageLoader<Payload = Value>>>,
    {
        let services = Services {
            shutdown_rx: &self.shutdown_rx,
            timer_manager: &self.timers,
            state_manager: manager,
            stop,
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
        Ok(timeout(GUARD, crashed).await?)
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
