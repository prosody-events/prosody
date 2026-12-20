//! A whole context commit of a timer, and of a deferred message that a timer
//! reloads.
//!
//! The sends of a timer derive their identities from the timer as it first
//! fired, with its tag. The sends of a reloaded message derive them from the
//! message. A context commit publishes the held sends and retires no source.
//! The settle then records the dedup id of a reloaded message and retires
//! only the attempt that fired. A replacement timer at the same time stays.

use std::pin::pin;
use std::sync::Arc;

use color_eyre::eyre::{OptionExt, Result, ensure};
use futures::StreamExt;
use quickcheck::QuickCheck;
use serde_json::Value;
use uuid::Uuid;

use super::super::{IDENTITY, registry};
use super::{Commit, Plan, Publisher, Tally, filter};
use crate::Key;
use crate::consumer::DemandType;
use crate::consumer::event_context::EventContext;
use crate::consumer::message::{ConsumerMessage, UncommittedEvent};
use crate::consumer::middleware::deduplication::{DeduplicationStore, MemoryDeduplicationStore};
use crate::consumer::middleware::tests::test_support::faults::retry;
use crate::consumer::middleware::tests::test_support::paused;
use crate::consumer::middleware::{
    FallibleEventHandler, FallibleHandler, Settlement, SettlementHandler,
};
use crate::consumer::partition::ShutdownPhase;
use crate::consumer::partition::dispatch::{Services, process_event};
use crate::loader::MemoryLoader;
use crate::otel::SpanRelation;
use crate::record::timer_source;
use crate::state::TimerEventRef;
use crate::state::manager::test_manager;
use crate::state::memory::{MemoryCellStore, MemoryCells};
use crate::state::session::{MarkerAccessExt, MessageMarker, Reload};
use crate::telemetry::Telemetry;
use crate::timers::store::memory::memory_store;
use crate::timers::test_support::{own_past_slabs, setup_timer_manager_with_store, test_segment};
use crate::timers::{TimerType, Trigger};

/// A layer outside the dedup filter. With `reload`, a timer call points its
/// dedup id at that message before the inner layers run, as the reload of a
/// deferred message does.
#[derive(Clone)]
struct Reloading<T> {
    inner: T,
    reload: Option<Uuid>,
}

impl<T: FallibleHandler> FallibleHandler for Reloading<T> {
    type Error = T::Error;
    type Output = T::Output;
    type Payload = T::Payload;

    async fn on_message<C>(
        &self,
        context: C,
        message: ConsumerMessage<T::Payload>,
        demand_type: DemandType,
    ) -> Result<T::Output, T::Error>
    where
        C: EventContext<Payload = T::Payload>,
    {
        self.inner.on_message(context, message, demand_type).await
    }

    async fn on_excise<C>(
        &self,
        context: C,
        message: ConsumerMessage<()>,
        demand_type: DemandType,
    ) -> Result<T::Output, T::Error>
    where
        C: EventContext<Payload = T::Payload>,
    {
        self.inner.on_excise(context, message, demand_type).await
    }

    async fn on_timer<C>(
        &self,
        context: C,
        trigger: Trigger,
        demand_type: DemandType,
    ) -> Result<T::Output, T::Error>
    where
        C: EventContext<Payload = T::Payload>,
    {
        if let (Some(id), Ok(marker)) = (self.reload, context.marker_identity()) {
            marker.set_reload(Reload::Message(MessageMarker::new(id)));
        }
        self.inner.on_timer(context, trigger, demand_type).await
    }

    async fn after_commit<C>(&self, context: C, result: Result<T::Output, T::Error>)
    where
        C: EventContext<Payload = T::Payload>,
    {
        self.inner.after_commit(context, result).await;
    }

    async fn after_abort<C>(&self, context: C, result: Result<T::Output, T::Error>)
    where
        C: EventContext<Payload = T::Payload>,
    {
        self.inner.after_abort(context, result).await;
    }

    async fn shutdown(self) {
        self.inner.shutdown().await;
    }
}

impl<T: FallibleHandler> FallibleEventHandler for Reloading<T> {}

impl<T: SettlementHandler> SettlementHandler for Reloading<T> {
    fn settlement(result: Result<&T::Output, &T::Error>) -> Settlement {
        T::settlement(result)
    }
}

/// An application timer fires. Its call schedules a replacement at its own
/// time, writes the count, sends one record, and commits the attempt. It
/// fails until its attempt `heals`. With `deferred`, the call first points
/// its dedup id at a message, as the reload of a deferred message does.
///
/// - Each commit retires no source: the message has no dedup record.
/// - Each commit returns after the broker confirmed the record.
/// - Each attempt publishes the record, so it gets one retry duplicate for
///   each attempt after the first. No copy lacks a handler call. Each copy
///   has the identity of the message, or of the timer with its first tag.
/// - After the settle, the message has its dedup record. The replacement
///   timer stays with its own tag. Each replay of the retirement of the
///   timer that fired keeps the replacement.
///
/// A replacement at the same time can fire during the run. The fixture never
/// dispatches it.
#[test]
fn prop_a_timer_commit_keeps_its_identity() {
    fn property(heals: u8, deferred: bool) -> Result<()> {
        paused(timer_commit(usize::from(heals % 3 + 1), deferred))
    }
    QuickCheck::new().quickcheck(property as fn(u8, bool) -> Result<()>);
}

async fn timer_commit(heals: usize, deferred: bool) -> Result<()> {
    let key = Key::from("k0");
    let store = memory_store(test_segment("boundary", 300_u32));
    let past = own_past_slabs(&store).await?;
    let (stream, timers, shutdown) =
        setup_timer_manager_with_store(store, ShutdownPhase::default(), &Telemetry::new()).await?;
    let mut stream = pin!(stream);
    let fired = Trigger::new(
        key.clone(),
        past,
        TimerType::Application,
        tracing::Span::current(),
    );
    let original = TimerEventRef::new(fired.timer_type, fired.time, fired.tag);
    timers.schedule_trigger(fired).await?;
    let pending = stream.next().await.ok_or_eyre("the timer never fired")?;

    let segment = Uuid::new_v4();
    let dedup = MemoryDeduplicationStore::new();
    let reload = deferred.then(Uuid::new_v4);
    let tally = Tally::default();
    let publisher = Publisher {
        plan: Plan {
            at: 0,
            commit: Commit::Whole,
            heals,
            crash: false,
        },
        ids: Arc::from_iter(reload),
        dedup: dedup.clone(),
        tally: tally.clone(),
    };
    let manager = test_manager(
        MemoryCellStore::new(MemoryCells::new()),
        dedup.clone(),
        registry()?,
        segment,
        (),
        MemoryLoader::<Value>::new(),
    );
    let shutdown_rx = shutdown.subscribe();
    let services = Services {
        shutdown_rx: &shutdown_rx,
        timer_manager: &timers,
        state_manager: &manager,
    };
    let handler = retry(Reloading {
        inner: filter(publisher, dedup.clone()),
        reload,
    })?;
    let event = UncommittedEvent::Timer(pending);
    let relation = SpanRelation::default();
    process_event(event, &handler, services, IDENTITY, relation).await;

    for seen in tally.seen.lock().iter() {
        ensure!(seen.committed, "a commit failed: {seen:?}");
        ensure!(
            seen.retired.is_empty(),
            "a commit retired a source: {seen:?}"
        );
        ensure!(
            seen.published.contains(&0),
            "a commit returned before its record: {seen:?}"
        );
    }
    let source = reload.unwrap_or_else(|| timer_source(segment, &key, original));
    tally.check(1, |_| heals - 1, |_| source)?;
    if let Some(id) = reload {
        ensure!(
            dedup.exists(id).await?,
            "the settle left the message without a record"
        );
    }

    let replacement = timers
        .current_timer_tag(&key, original.time, original.timer_type)
        .await?;
    ensure!(
        replacement.is_some_and(|tag| tag != original.tag),
        "the key row holds {replacement:?}, not a replacement of tag {}",
        original.tag
    );
    for replay in 0..2_u8 {
        timers.retire_committed(&key, original).await?;
        let current = timers
            .current_timer_tag(&key, original.time, original.timer_type)
            .await?;
        let scheduled = timers.scheduled_times(&key, TimerType::Application).await?;
        ensure!(
            current == replacement && scheduled.contains(&original.time),
            "replay {replay} of the retirement removed the replacement: {current:?}, {scheduled:?}"
        );
    }
    shutdown.send_replace(ShutdownPhase::Cancelling);
    Ok(())
}
