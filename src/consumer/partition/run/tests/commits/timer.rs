//! A whole context commit of a timer, and of a deferred message that a timer
//! reloads.
//!
//! The sends of a timer derive their identities from the timer as it first
//! fired, with its tag. The sends of a reloaded message derive them from the
//! message. A context commit publishes the held sends and retires no source.
//! On a partition that sends transactionally, its decision names no message
//! and no timer, so the current timer stays eligible. The settle then records
//! the dedup id of a reloaded message and retires only the attempt that
//! fired. A replacement timer at the same time stays.

use std::pin::pin;
use std::sync::Arc;

use color_eyre::eyre::{OptionExt, Result, bail, ensure};
use futures::StreamExt;
use quickcheck::QuickCheck;
use serde_json::Value;
use tokio::select;
use tokio::sync::watch;
use tokio::time::timeout;
use tracing::Span;
use uuid::Uuid;

use super::super::{IDENTITY, registry};
use super::selected::{self, Decisions, Stall, check_commit_run, check_log};
use super::{Commit, Expect, GUARD, KEY, Plan, Publisher, Tally, filter};
use crate::Key;
use crate::consumer::event_context::EventContext;
use crate::consumer::message::{ConsumerMessage, UncommittedEvent};
use crate::consumer::middleware::deduplication::{DeduplicationStore, MemoryDeduplicationStore};
use crate::consumer::middleware::tests::test_support::faults::retry;
use crate::consumer::middleware::tests::test_support::paused;
use crate::consumer::middleware::{
    FallibleEventHandler, FallibleHandler, Settlement, SettlementHandler,
};
use crate::consumer::partition::dispatch::{Services, process_event};
use crate::consumer::partition::{ShutdownPhase, Stop};
use crate::consumer::{DemandType, EventHandler};
use crate::decision::Decision;
use crate::loader::{MemoryLoader, MessageLoader};
use crate::otel::SpanRelation;
use crate::record::timer_source;
use crate::state::TimerEventRef;
use crate::state::manager::{PartitionStateManager, test_manager};
use crate::state::memory::{MemoryCellStore, MemoryCells};
use crate::state::session::{EventSession, MarkerAccessExt, MessageMarker, Reload};
use crate::telemetry::Telemetry;
use crate::timers::store::TriggerStore;
use crate::timers::store::memory::memory_store;
use crate::timers::test_support::{own_past_slabs, setup_timer_manager_with_store, test_segment};
use crate::timers::{TimerManager, TimerType, Trigger};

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
/// - With `deferred`, each commit leaves the message without a dedup record, so
///   it retires no source.
/// - Each commit returns after the broker confirmed a copy of the record for
///   each attempt. With `selected`, it first saves a decision that names an
///   empty list of messages, so it retires neither the timer nor the message.
///   The end of the attempt then flushes no send and adds no Kafka transaction.
/// - Each attempt publishes the record, so it gets one retry duplicate for each
///   attempt after the first. No copy lacks a handler call. Each copy has the
///   identity of the message, or of the timer with its first tag.
/// - After the settle, the message has its dedup record. The replacement timer
///   stays with its own tag.
///
/// With `stall`, the first commit of a selected partition stops at a point of
/// its decision, as at a crash. The next owner then recovers the saved
/// decision before any dispatch. It resends the record of an open
/// transaction, which Kafka aborts. It then clears the row and retires no
/// source: the timer and the message stay eligible.
///
/// A replacement at the same time can fire during the run. The fixture never
/// dispatches it.
#[test]
fn prop_a_timer_commit_keeps_its_identity() {
    fn property(heals: u8, deferred: bool, selected: bool, stall: u8) -> Result<()> {
        let stall = [None, Some(Stall::Decided), Some(Stall::Clearing)][usize::from(stall % 3)];
        let stall = stall.filter(|_| selected);
        paused(timer_commit(
            usize::from(heals % 3 + 1),
            deferred,
            selected,
            stall,
        ))
    }
    QuickCheck::new().quickcheck(property as fn(u8, bool, bool, u8) -> Result<()>);
}

/// A timer whose first attempt fails after its commit, on an ordinary and on a
/// selected partition. Both attempts send with the identity of the tag that
/// fired. The settle of the second attempt retires only that tag, so the
/// replacement that the attempts scheduled stays.
#[test]
fn a_retried_timer_keeps_its_first_tag() -> Result<()> {
    for selected in [false, true] {
        paused(timer_commit(2, false, selected, None))?;
    }
    Ok(())
}

/// A final flush publishes the only send of an application timer.
/// After the store clears the decision, a new owner must find no delivery
/// to repeat. The call writes no state and schedules no replacement.
#[test]
fn a_cleared_decision_cannot_publish_a_timer_twice() -> Result<()> {
    let store = memory_store(test_segment("retirement", 300_u32));
    let segment = store.segment_id();
    let cells = selected::cells(&MemoryCellStore::new(MemoryCells::new()), false)?;
    let dedup = MemoryDeduplicationStore::new();
    let tally = Tally::default();
    let publisher = Publisher {
        plan: Plan {
            at: 1,
            commit: Commit::Whole,
            heals: 1,
            crash: false,
            overflows: false,
        },
        writes: false,
        reschedule: false,
        ids: Arc::from([]),
        shapes: Arc::from([]),
        dedup: dedup.clone(),
        tally: tally.clone(),
    };
    let handler = retry(filter(publisher, dedup.clone()))?;
    let key = Key::from(KEY);
    let kind = TimerType::Application;

    // Drop the runtime at the crash so no task can finish the delivery.
    let (decisions, original) = paused(async {
        let time = own_past_slabs(&store).await?;
        let (stream, timers, shutdown) = setup_timer_manager_with_store(
            store.clone(),
            ShutdownPhase::default(),
            &Telemetry::new(),
        )
        .await?;
        let decisions = Decisions::new(&cells, tally.decisions.clone()).await?;
        let first = decisions.stalling(Stall::Cleared, tally.crashed.clone());
        let owner = selected::owner(&cells, dedup.clone(), segment, &tally.broker, first)?;
        timers
            .schedule_trigger(Trigger::new(key.clone(), time, kind, Span::current()))
            .await?;
        let pending = timeout(GUARD, pin!(stream).next())
            .await?
            .ok_or_eyre("the timer never fired")?;
        let original = TimerEventRef::new(kind, time, pending.trigger().tag);
        let event = UncommittedEvent::Timer(pending);
        let rx = shutdown.subscribe();
        let crashed = dispatch(event, &handler, &timers, &owner, &rx, &tally).await;
        ensure!(crashed == Some(true), "the first owner missed the clear");
        ensure!(
            decisions.saved().await?.is_none(),
            "the decision survived the clear"
        );
        ensure!(
            tally.broker.commits() == 1,
            "Kafka did not commit once before the clear"
        );
        shutdown.send_replace(ShutdownPhase::Cancelling);
        Ok((decisions, original))
    })?;

    paused(async {
        let broker = tally.broker.restarted();
        let owner = selected::owner(&cells, dedup, segment, &broker, decisions)?;
        let (stream, timers, shutdown) = setup_timer_manager_with_store(
            store.clone(),
            ShutdownPhase::default(),
            &Telemetry::new(),
        )
        .await?;
        timeout(GUARD, owner.recover(&timers)).await??;

        // Only a slab row can deliver a timer. Check the key row separately.
        let tag = timers.current_timer_tag(&key, original.time, kind).await?;
        let slab = original.time.epoch_seconds() / store.slab_size().seconds();
        let row = pin!(store.get_slab_triggers_all_types(slab))
            .next()
            .await
            .transpose()?;
        if row.is_some() {
            let pending = timeout(GUARD, pin!(stream).next())
                .await?
                .ok_or_eyre("the stored timer never fired")?;
            ensure!(
                pending.trigger().tag == original.tag,
                "the timer changed tags"
            );
            let event = UncommittedEvent::Timer(pending);
            let rx = shutdown.subscribe();
            let ended = dispatch(event, &handler, &timers, &owner, &rx, &tally).await;
            ensure!(ended == Some(false), "the second delivery did not finish");
        }
        shutdown.send_replace(ShutdownPhase::Cancelling);
        tally.check(1, |_| (1, 1), |_| timer_source(segment, &key, original))?;
        ensure!(row.is_none(), "the cleared decision left a slab row");
        ensure!(tag.is_none(), "the cleared decision left timer tag {tag:?}");
        Ok(())
    })
}

/// The timer that fires in a fixture, on the partition of `segment`, and
/// the message that its call points its dedup id at, if any.
struct Fired {
    key: Key,
    original: TimerEventRef,
    segment: Uuid,
    reload: Option<Uuid>,
}

impl Fired {
    /// The send source of the call: the message, or the timer with its first
    /// tag.
    fn source(&self) -> Uuid {
        (self.reload).unwrap_or_else(|| timer_source(self.segment, &self.key, self.original))
    }
}

async fn timer_commit(
    heals: usize,
    deferred: bool,
    selected: bool,
    stall: Option<Stall>,
) -> Result<()> {
    let key = Key::from(KEY);
    let store = memory_store(test_segment("commits", 300_u32));
    let past = own_past_slabs(&store).await?;
    let (stream, timers, shutdown) =
        setup_timer_manager_with_store(store, ShutdownPhase::default(), &Telemetry::new()).await?;
    let mut stream = pin!(stream);
    let trigger = Trigger::new(key.clone(), past, TimerType::Application, Span::current());
    let fired = Fired {
        key,
        original: TimerEventRef::new(trigger.timer_type, trigger.time, trigger.tag),
        segment: Uuid::new_v4(),
        reload: deferred.then(Uuid::new_v4),
    };
    timers.schedule_trigger(trigger).await?;
    let event = UncommittedEvent::Timer(stream.next().await.ok_or_eyre("the timer never fired")?);

    let dedup = MemoryDeduplicationStore::new();
    let tally = Tally::default();
    let publisher = Publisher {
        plan: Plan {
            at: 0,
            commit: Commit::Whole,
            heals,
            crash: false,
            overflows: false,
        },
        writes: true,
        reschedule: true,
        ids: Arc::from_iter(fired.reload),
        shapes: Arc::from([]),
        dedup: dedup.clone(),
        tally: tally.clone(),
    };
    let raw = MemoryCellStore::new(MemoryCells::new());
    let shutdown_rx = shutdown.subscribe();
    let handler = retry(Reloading {
        inner: filter(publisher, dedup.clone()),
        reload: fired.reload,
    })?;
    let segment = fired.segment;
    if selected {
        let cells = selected::cells(&raw, false)?;
        let decisions = Decisions::new(&cells, tally.decisions.clone()).await?;
        let first = match stall {
            Some(stall) => decisions.stalling(stall, tally.crashed.clone()),
            None => decisions.clone(),
        };
        let manager = selected::owner(&cells, dedup.clone(), segment, &tally.broker, first)?;
        let crashed = dispatch(event, &handler, &timers, &manager, &shutdown_rx, &tally).await;
        ensure!(
            crashed == Some(stall.is_some()),
            "the first owner ended with {crashed:?}, expected a stop at {stall:?}"
        );
        if stall.is_some() {
            let broker = tally.broker.restarted();
            broker.expire();
            let next = selected::owner(&cells, dedup.clone(), segment, &broker, decisions.clone())?;
            restart(&tally, &next, &decisions, &timers, &fired, &dedup).await?;
            shutdown.send_replace(ShutdownPhase::Cancelling);
            return Ok(());
        }
    } else {
        let loader = MemoryLoader::<Value>::new();
        let manager = test_manager(raw, dedup.clone(), registry()?, segment, (), loader);
        let ended = dispatch(event, &handler, &timers, &manager, &shutdown_rx, &tally).await;
        ensure!(ended == Some(false), "the dispatch ended with {ended:?}");
    }

    tally.check_commits(0, heals, &[], |attempt| Expect {
        outcome: Ok(()),
        retired: Vec::new(),
        own: attempt,
        earlier: true,
        decision: selected.then_some((0..0, 1)),
    })?;
    if selected {
        let commits = tally.broker.commits();
        ensure!(
            commits == heals,
            "{commits} Kafka transactions for {heals} commits, so the final empty flush added one"
        );
        check_log(&tally.decisions, &tally.broker)?;
    }
    tally.check(1, |_| (heals, heals), |_| fired.source())?;
    if let Some(id) = fired.reload {
        ensure!(
            dedup.exists(id).await?,
            "the settle left the message without a record"
        );
    }

    let Fired { key, original, .. } = &fired;
    let replacement = timers
        .current_timer_tag(key, original.time, original.timer_type)
        .await?;
    ensure!(
        replacement.is_some_and(|tag| tag != original.tag),
        "the key row holds {replacement:?}, not a replacement of tag {}",
        original.tag
    );
    shutdown.send_replace(ShutdownPhase::Cancelling);
    Ok(())
}

/// Dispatches `event` to `handler` on the partition of `manager`. Returns
/// whether the dispatch stopped at a crash point of `tally` first, or `None`
/// when the hang guard ended it.
async fn dispatch<T, S, M>(
    event: UncommittedEvent<S, Value>,
    handler: &T,
    timers: &TimerManager<S>,
    manager: &M,
    shutdown_rx: &watch::Receiver<ShutdownPhase>,
    tally: &Tally,
) -> Option<bool>
where
    T: EventHandler<Payload = Value>,
    S: TriggerStore,
    M: PartitionStateManager<Session: EventSession<Loader: MessageLoader<Payload = Value>>>,
{
    let services = Services {
        shutdown_rx,
        timer_manager: timers,
        state_manager: manager,
        stop: &Stop::new("test-topic".into(), 0),
    };
    let relation = SpanRelation::default();
    let process = Box::pin(process_event(event, handler, services, IDENTITY, relation));
    let crashed = async {
        select! {
            () = process => false,
            () = tally.crashed.notified() => true,
        }
    };
    timeout(GUARD, crashed).await.ok()
}

/// Recovers the decision that the stalled first commit saved, as `next`, the
/// next owner, and checks the result. The decision names no message, so
/// recovery retires neither the timer nor the message of `fired`. One copy
/// of the record of the first call stays visible, with the identity that
/// its source derives.
async fn restart<M: PartitionStateManager>(
    tally: &Tally,
    next: &M,
    decisions: &Decisions,
    timers: &TimerManager<impl TriggerStore>,
    fired: &Fired,
    dedup: &MemoryDeduplicationStore,
) -> Result<()> {
    let recovered = timeout(GUARD, next.recover(timers)).await;
    ensure!(
        matches!(recovered, Ok(Ok(()))),
        "the next owner did not recover the saved decision"
    );
    let saved = decisions.saved().await?;
    ensure!(saved.is_none(), "recovery left the decision {saved:?}");
    check_log(&tally.decisions, &tally.broker)?;
    let decided = (tally.decisions.lock().first()).map(|logged| logged.decision.clone());
    let Some([run]) = decided.as_ref().map(Decision::runs) else {
        bail!("the first commit saved {decided:?}");
    };
    check_commit_run(run, &[], 0..0, 1)?;

    ensure!(tally.seen.lock().is_empty(), "the stalled commit returned");
    tally.check(1, |_| (1, 1), |_| fired.source())?;
    if let Some(id) = fired.reload {
        ensure!(
            !dedup.exists(id).await?,
            "recovery recorded the message, which the decision does not name"
        );
    }
    let Fired { key, original, .. } = fired;
    let stays = timers
        .current_timer_tag(key, original.time, original.timer_type)
        .await?;
    ensure!(stays.is_some(), "recovery retired the timer");
    Ok(())
}
