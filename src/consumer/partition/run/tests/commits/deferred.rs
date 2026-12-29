//! A deferred message or timer stays in the queue until its event commits.
//!
//! The reload runs the real defer handler outside the dedup filter, on a
//! selected or ordinary partition. A crash before the decision runs the
//! reload again. After a crash that follows the decision, the two differ:
//!
//! - Recovery records the dedup id of a message, so the next retry skips the
//!   handler, and the event publishes each held record once.
//! - A timer has no dedup id, so the next retry runs the handler again. It
//!   publishes each record again, with the same identity.
//!
//! In each case the commit hook empties the queue.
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
use crate::consumer::middleware::defer::timer::handler::TimerDeferHandler;
use crate::consumer::middleware::defer::timer::store::TimerDeferStore;
use crate::consumer::middleware::defer::timer::store::memory::MemoryTimerDeferStore;
use crate::consumer::middleware::tests::test_support::faults::retry;
use crate::consumer::middleware::tests::test_support::paused;
use crate::consumer::partition::dispatch::{Services, process_event};
use crate::consumer::partition::{Assignment, ShutdownPhase};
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

/// Each reload sends through the producer of its input partition.
/// Selecting only the output topic must leave the send ordinary.
#[derive(Clone, Copy, Debug)]
enum Traffic {
    Ordinary,
    Commit,
    Empty,
    Selected(Option<Stall>),
}

/// A retry before the decision repeats the handler. A retry after the
/// decision skips the handler of a message and repeats the handler of a timer.
/// Each copy has the original source ID.
#[test]
fn a_reload_keeps_its_queue_entry_until_its_commit() -> Result<()> {
    for (retries, writes) in [
        (TimerType::DeferredMessage, true),
        (TimerType::DeferredMessage, false),
        (TimerType::DeferredTimer, true),
        (TimerType::DeferredTimer, false),
    ] {
        for traffic in [
            Traffic::Ordinary,
            Traffic::Commit,
            Traffic::Empty,
            Traffic::Selected(None),
            Traffic::Selected(Some(Stall::Deciding)),
            Traffic::Selected(Some(Stall::Decided)),
        ] {
            paused(reload(retries, writes, traffic))
                .wrap_err_with(|| format!("{retries:?}, writes {writes}, {traffic:?}"))?;
        }
    }
    Ok(())
}

/// What one reload fixture shares.
struct Fixture<S: TriggerStore> {
    /// The type of the retry timer, which tells a message from a timer.
    retries: TimerType,
    traffic: Traffic,
    key: Key,
    /// The time of the queued entry and of its retry timer.
    past: CompactDateTime,
    segment: Uuid,
    timers: TimerManager<S>,
    assignment: Assignment,
    dedup: MemoryDeduplicationStore,
    tally: Tally,
}

async fn reload(retries: TimerType, writes: bool, traffic: Traffic) -> Result<()> {
    let store = memory_store(test_segment("deferred", 300_u32));
    let past = own_past_slabs(&store).await?;
    let (stream, timers, shutdown) =
        setup_timer_manager_with_store(store, ShutdownPhase::default(), &Telemetry::new()).await?;
    let stream = pin!(stream);
    let fixture = Fixture {
        retries,
        traffic,
        key: Key::from(KEY),
        past,
        segment: Uuid::new_v4(),
        timers,
        assignment: shutdown.clone(),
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
        reschedule: false,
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
    if retries == TimerType::DeferredMessage {
        fixture.reload_message(inner, stream).await?;
    } else {
        fixture.reload_timer(inner, stream).await?;
    }
    shutdown.advance(ShutdownPhase::Cancelling);
    Ok(())
}

impl<S: TriggerStore> Fixture<S> {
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
        self.run(&handler, queued, source, stream).await
    }

    /// Queues an application timer and reloads it through the timer defer
    /// handler over `inner`.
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
        let timer = Trigger::for_testing(self.key.clone(), self.past, TimerType::Application);
        queue.defer_first_timer(&timer).await?;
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
        let fired = TimerEventRef::new(timer.timer_type, timer.time, timer.tag);
        let source = timer_source(self.segment, KEY, fired);
        let queued = async || Ok(queue.is_deferred(&self.key).await?.is_some());
        self.run(&handler, queued, source, stream).await
    }

    /// A crash must preserve the queue entry until the next owner commits it.
    /// `queued` tells whether the queue has an entry.
    async fn run<H, St>(
        &self,
        handler: &H,
        queued: impl AsyncFn() -> Result<bool>,
        source: Uuid,
        mut stream: Pin<&mut St>,
    ) -> Result<()>
    where
        H: EventHandler<Payload = Value>,
        St: Stream<Item = PendingTimer<S>>,
    {
        let Self { tally, dedup, .. } = self;
        let trigger = Trigger::new(self.key.clone(), self.past, self.retries, Span::current());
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
        let owner = first.partition(
            dedup.clone(),
            self.segment,
            &tally.broker,
            inputs,
            &self.assignment,
        )?;
        owner.recover(&self.timers).await?;
        let event = fired(self.retries, stream.as_mut()).await?;
        let crashed = self.dispatch(event, handler, &owner).await?;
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
            let next = decisions.owner(dedup.clone(), self.segment, &broker, &self.assignment)?;
            next.recover(&self.timers).await?;
            let event = fired(self.retries, stream).await?;
            let ended = self.dispatch(event, handler, &next).await?;
            ensure!(!ended, "the retry stopped before completion");
        }

        let is_message = self.retries == TimerType::DeferredMessage;
        let repeats = stall == Some(Stall::Decided) && !is_message;
        let calls = if repeats || stall == Some(Stall::Deciding) {
            2
        } else {
            1
        };
        let copies = match self.traffic {
            Traffic::Empty => 0,
            _ if repeats => 2,
            _ => 1,
        };
        tally.check(1, |_| (calls, copies), |_| source)?;
        let transactional = matches!(self.traffic, Traffic::Selected(_));
        ensure!(
            tally.broker.commits() == if transactional { copies } else { 0 },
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
            dedup.exists(source).await? == is_message,
            "the reload of a {:?} timer committed with the wrong dedup record",
            self.retries
        );
        ensure!(
            !queued().await?,
            "the queue kept the entry of a committed reload"
        );
        Ok(())
    }

    /// Dispatches `event` to `handler` on the partition of `manager`. Returns
    /// whether the dispatch stopped at a crash point.
    async fn dispatch<H, M>(&self, event: PendingTimer<S>, handler: &H, manager: &M) -> Result<bool>
    where
        H: EventHandler<Payload = Value>,
        M: PartitionStateManager<Session: EventSession<Loader: MessageLoader<Payload = Value>>>,
    {
        let services = Services {
            timer_manager: &self.timers,
            state_manager: manager,
            assignment: &self.assignment,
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

/// The next timer must have the type `retries`.
async fn fired<S, St>(retries: TimerType, mut stream: Pin<&mut St>) -> Result<PendingTimer<S>>
where
    S: TriggerStore,
    St: Stream<Item = PendingTimer<S>>,
{
    let next = timeout(GUARD, stream.next()).await?;
    let pending = next.ok_or_eyre("the retry timer never fired")?;
    ensure!(
        pending.timer_type() == retries,
        "a {:?} timer fired, expected the retry timer",
        pending.timer_type()
    );
    Ok(pending)
}
