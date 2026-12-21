//! A committed timer cannot publish its send again after a restart.

use std::pin::pin;
use std::sync::Arc;

use color_eyre::eyre::{OptionExt, Result, bail, ensure};
use futures::StreamExt;
use tokio::select;
use tokio::time::timeout;
use tracing::Span;

use super::super::selected::{self, Cells, Decisions, Stall};
use super::super::{Adapter, Commit, Filter, GUARD, KEY, Plan, Publisher, Tally, filter};
use super::dispatch;
use crate::Key;
use crate::consumer::message::UncommittedEvent;
use crate::consumer::middleware::deduplication::MemoryDeduplicationStore;
use crate::consumer::middleware::retry::RetryHandler;
use crate::consumer::middleware::tests::test_support::faults::retry;
use crate::consumer::middleware::tests::test_support::paused;
use crate::consumer::partition::ShutdownPhase;
use crate::record::timer_source;
use crate::state::TimerEventRef;
use crate::state::manager::PartitionStateManager;
use crate::state::memory::{MemoryCellStore, MemoryCells};
use crate::telemetry::Telemetry;
use crate::timers::store::TriggerStore;
use crate::timers::store::memory::memory_store;
use crate::timers::test_support::{own_past_slabs, setup_timer_manager_with_store, test_segment};
use crate::timers::{TimerType, Trigger};

/// The stores and observations that survive each owner.
struct Fixture {
    store: Adapter,
    cells: Cells,
    dedup: MemoryDeduplicationStore,
    tally: Tally,
}

#[derive(Clone, Copy)]
enum Stop {
    Cleared,
    Shutdown,
}

/// A final flush publishes the only send of an application timer.
/// After the store clears the decision, a new owner must find no delivery
/// to repeat. The call writes no state and schedules no replacement.
#[test]
fn a_cleared_decision_cannot_publish_a_timer_twice() -> Result<()> {
    restart(Stop::Cleared)
}

/// Shutdown after Kafka commits can prevent the scheduler from deleting
/// the timer. Recovery must still have the decision to finish that work.
#[test]
fn scheduler_shutdown_keeps_the_timer_decision_for_recovery() -> Result<()> {
    restart(Stop::Shutdown)
}

fn restart(stop: Stop) -> Result<()> {
    let fixture = Fixture {
        store: memory_store(test_segment("retirement", 300_u32)),
        cells: selected::cells(&MemoryCellStore::new(MemoryCells::new()), false)?,
        dedup: MemoryDeduplicationStore::new(),
        tally: Tally::default(),
    };
    // Drop the runtime at the crash so no task can finish the delivery.
    let (decisions, original) = paused(fixture.first(stop))?;
    paused(fixture.next(&decisions, original))
}

impl Fixture {
    fn handler(&self) -> Result<RetryHandler<Filter<MemoryDeduplicationStore>>> {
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
            dedup: self.dedup.clone(),
            tally: self.tally.clone(),
        };
        retry(filter(publisher, self.dedup.clone()))
    }

    async fn first(&self, stop: Stop) -> Result<(Decisions, TimerEventRef)> {
        let Self {
            store,
            cells,
            dedup,
            tally,
        } = self;
        let segment = store.segment_id();
        let handler = self.handler()?;
        let key = Key::from(KEY);
        let kind = TimerType::Application;
        let time = own_past_slabs(store).await?;
        let (stream, timers, shutdown) = setup_timer_manager_with_store(
            store.clone(),
            ShutdownPhase::default(),
            &Telemetry::new(),
        )
        .await?;
        let mut stream = pin!(stream);
        let decisions = Decisions::new(cells, tally.decisions.clone()).await?;
        let first = match stop {
            Stop::Cleared => decisions.stalling(Stall::Cleared, tally.crashed.clone()),
            Stop::Shutdown => decisions.clone(),
        };
        let owner = selected::owner(cells, dedup.clone(), segment, &tally.broker, first)?;
        timers
            .schedule_trigger(Trigger::new(key.clone(), time, kind, Span::current()))
            .await?;
        let pending = timeout(GUARD, stream.next())
            .await?
            .ok_or_eyre("the timer never fired")?;
        let original = TimerEventRef::new(kind, time, pending.trigger().tag);
        let event = UncommittedEvent::Timer(pending);
        let rx = shutdown.subscribe();
        let process = dispatch(event, &handler, &timers, &owner, &rx, tally);
        match stop {
            Stop::Cleared => {
                ensure!(
                    process.await == Some(true),
                    "the first owner missed the clear"
                );
                ensure!(
                    decisions.saved().await?.is_none(),
                    "the decision survived the clear"
                );
            }
            Stop::Shutdown => {
                let reply = tally.broker.hold_returns().await;
                let mut process = pin!(process);
                select! {
                    () = tally.broker.applied() => {}
                    ended = &mut process => bail!("dispatch ended before Kafka committed: {ended:?}"),
                }
                shutdown.send_replace(ShutdownPhase::Cancelling);
                ensure!(
                    timeout(GUARD, stream.next()).await?.is_none(),
                    "another timer fired"
                );
                drop(reply);
                ensure!(
                    process.await == Some(false),
                    "shutdown stalled the dispatch"
                );
                ensure!(
                    decisions.saved().await?.is_some(),
                    "shutdown lost the timer decision"
                );
                let tag = timers.current_timer_tag(&key, time, kind).await?;
                ensure!(
                    tag == Some(original.tag),
                    "the stopped scheduler changed the timer"
                );
            }
        }
        ensure!(
            tally.broker.commits() == 1,
            "the first owner did not commit once"
        );
        Ok((decisions, original))
    }

    async fn next(&self, decisions: &Decisions, original: TimerEventRef) -> Result<()> {
        let Self {
            store,
            cells,
            dedup,
            tally,
        } = self;
        let segment = store.segment_id();
        let handler = self.handler()?;
        let key = Key::from(KEY);
        let kind = original.timer_type;
        let broker = tally.broker.restarted();
        let owner = selected::owner(cells, dedup.clone(), segment, &broker, decisions.clone())?;
        let (stream, timers, shutdown) = setup_timer_manager_with_store(
            store.clone(),
            ShutdownPhase::default(),
            &Telemetry::new(),
        )
        .await?;
        timeout(GUARD, owner.recover(&timers)).await??;
        ensure!(
            decisions.saved().await?.is_none(),
            "recovery left the timer decision"
        );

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
            let ended = dispatch(event, &handler, &timers, &owner, &rx, tally).await;
            ensure!(ended == Some(false), "the second delivery did not finish");
        }
        shutdown.send_replace(ShutdownPhase::Cancelling);
        tally.check(1, |_| (1, 1), |_| timer_source(segment, &key, original))?;
        ensure!(row.is_none(), "the cleared decision left a slab row");
        ensure!(tag.is_none(), "the cleared decision left timer tag {tag:?}");
        Ok(())
    }
}
