//! A promote that becomes visible late cannot finish its event.
//!
//! The first owner stages the write of a message or a timer, and stops while
//! its promote is in flight. The second owner finds no commit evidence, so it
//! restores the old value, and stops. The promote then becomes visible. The
//! third owner must call the handler again. If it takes the late evidence as
//! proof, it finishes the source, and the write is lost.

use std::pin::pin;
use std::sync::Arc;

use color_eyre::eyre::{OptionExt, Result, bail, ensure};
use futures::StreamExt;
use serde_json::{Value, json};
use tokio::select;
use tokio::time::timeout;
use tracing::Span;

use super::super::leaf::{Script, Step};
use super::super::{Adapter, Event, IDENTITY, events, registry, tracker};
use super::{COUNT, Commit, GUARD, KEY, Plan, Publisher, Tally, filter};
use crate::Key;
use crate::consumer::message::UncommittedEvent;
use crate::consumer::middleware::deduplication::MemoryDeduplicationStore;
use crate::consumer::middleware::tests::test_support::faults::retry;
use crate::consumer::middleware::tests::test_support::{committed_json_value, paused};
use crate::consumer::partition::dispatch::{Services, process_event};
use crate::consumer::partition::offsets::OffsetTracker;
use crate::consumer::partition::{ShutdownPhase, Stop};
use crate::loader::MemoryLoader;
use crate::otel::SpanRelation;
use crate::state::manager::{Admission, PartitionStateManager, test_manager};
use crate::state::marker::EventMarker;
use crate::state::memory::{MemoryCellStore, MemoryCells};
use crate::state::store::CellStore;
use crate::state::tests::support::{CountingCellStore, HoldingCellStore, evidence_only};
use crate::state::{CollectionId, CollectionRef, StateKey, StateName, StateType};
use crate::telemetry::Telemetry;
use crate::timers::store::TriggerStore;
use crate::timers::store::memory::memory_store;
use crate::timers::test_support::{own_past_slabs, setup_timer_manager_with_store, test_segment};
use crate::timers::{TimerType, Trigger};

/// The stores and the handler calls that outlive each owner.
struct Fixture {
    timers: Adapter,
    raw: MemoryCellStore,
    dedup: MemoryDeduplicationStore,
    tally: Tally,
    collection: CollectionRef,
}

/// What an owner does with the key.
#[derive(Clone, Copy)]
enum Owner {
    /// Dispatches the event, and stops while the promote is in flight.
    Stages,
    /// Dispatches the event until it settles.
    Settles,
}

#[test]
fn a_late_promote_cannot_finish_a_message() -> Result<()> {
    late_promote(false)
}

#[test]
fn a_late_promote_cannot_finish_a_timer() -> Result<()> {
    late_promote(true)
}

/// Each owner has its own runtime, so no task of an owner outlives it.
fn late_promote(timer: bool) -> Result<()> {
    let timers = memory_store(test_segment("late", 300_u32));
    let state = StateKey::new(timers.segment_id(), Arc::from(KEY));
    let id = CollectionId::new(state, StateType::Application, StateName::try_new(COUNT)?);
    let fixture = Fixture {
        timers,
        raw: MemoryCellStore::new(MemoryCells::new()),
        dedup: MemoryDeduplicationStore::new(),
        tally: Tally::default(),
        collection: CollectionRef::new(id, None),
    };
    if timer {
        paused(fixture.schedule())?;
    }
    paused(fixture.dispatch(timer, Owner::Stages))?;
    let marker = paused(fixture.restore())?;
    if let Some(marker) = marker {
        paused(fixture.land(&marker))?;
    }
    paused(fixture.dispatch(timer, Owner::Settles))?;
    paused(fixture.check(timer))
}

impl Fixture {
    async fn schedule(&self) -> Result<()> {
        let time = own_past_slabs(&self.timers).await?;
        let trigger = Trigger::new(KEY.into(), time, TimerType::Application, Span::current());
        let (_stream, timers, _shutdown) = setup_timer_manager_with_store(
            self.timers.clone(),
            ShutdownPhase::default(),
            &Telemetry::new(),
        )
        .await?;
        timers.schedule_trigger(trigger).await?;
        Ok(())
    }

    /// Runs one owner that gets the event from its source.
    async fn dispatch(&self, timer: bool, owner: Owner) -> Result<()> {
        let (stream, timers, shutdown) = setup_timer_manager_with_store(
            self.timers.clone(),
            ShutdownPhase::default(),
            &Telemetry::new(),
        )
        .await?;
        let mut stream = pin!(stream);
        let source = tracker(1);
        let event = if timer {
            let fired = timeout(GUARD, stream.next()).await?;
            UncommittedEvent::Timer(fired.ok_or_eyre("the timer never fired")?)
        } else {
            message(&source).await?
        };

        let store = HoldingCellStore::new(self.raw.clone());
        let promote = store.holds().promotion(self.collection.id().name());
        promote.arm(match owner {
            Owner::Stages => 1,
            Owner::Settles => 0,
        });
        let segment = self.timers.segment_id();
        let loader = MemoryLoader::<Value>::new();
        let manager = test_manager(store, self.dedup.clone(), registry()?, segment, (), loader);
        let publisher = Publisher {
            plan: Plan {
                at: 1,
                commit: Commit::Whole,
                heals: 1,
                crash: false,
                overflows: false,
            },
            writes: true,
            reschedule: false,
            ids: Arc::from([]),
            shapes: Arc::from([]),
            dedup: self.dedup.clone(),
            tally: self.tally.clone(),
        };
        let handler = retry(filter(publisher, self.dedup.clone()))?;
        let services = Services {
            shutdown_rx: &shutdown.subscribe(),
            timer_manager: &timers,
            state_manager: &manager,
            stop: &Stop::new("test-topic".into(), 0),
        };
        let relation = SpanRelation::default();
        let process = Box::pin(process_event(event, &handler, services, IDENTITY, relation));
        match owner {
            Owner::Stages => select! {
                () = process => bail!("the first owner settled the event"),
                entered = timeout(GUARD, promote.entered()) => entered?,
            },
            Owner::Settles => {
                timeout(GUARD, process).await?;
                ensure!(
                    timer || source.shutdown().await == Some(0),
                    "the last owner left the offset uncommitted"
                );
            }
        }
        shutdown.send_replace(ShutdownPhase::Cancelling);
        Ok(())
    }

    /// Admits the key as the second owner. Returns the marker of the stage
    /// when the evidence of its promote can still become visible.
    ///
    /// The promote is older than each write of this admission, and the last
    /// write wins. So a write of the evidence hides the late evidence.
    async fn restore(&self) -> Result<Option<EventMarker>> {
        let staged = self.raw.marker_state(self.collection.id()).await?.staged;
        let marker = staged.ok_or_eyre("the first owner staged nothing")?;
        let store = CountingCellStore::new(self.raw.clone());
        let (_stream, timers, shutdown) = setup_timer_manager_with_store(
            self.timers.clone(),
            ShutdownPhase::default(),
            &Telemetry::new(),
        )
        .await?;
        let segment = self.timers.segment_id();
        let dedup = self.dedup.clone();
        let manager = test_manager(store.clone(), dedup, registry()?, segment, (), ());
        let admitted = manager
            .admit(KEY.into(), &timers, &shutdown.subscribe())
            .await;
        ensure!(admitted == Admission::Fresh, "admission: {admitted:?}");
        ensure!(self.value().await?.is_none(), "the stage was not restored");
        Ok((store.evidence_writes() == 0).then_some(marker))
    }

    /// Makes the late promote visible. The restore is newer, so its cells
    /// stay. Only the Committed row of the promote has no newer write.
    async fn land(&self, marker: &EventMarker) -> Result<()> {
        self.raw
            .commit_provisional(&self.collection, &evidence_only(marker), &[])
            .await?;
        Ok(())
    }

    async fn check(&self, timer: bool) -> Result<()> {
        let calls = self.tally.calls.lock().len();
        let value = self.value().await?;
        ensure!(
            calls == 2 && value == Some(json!(0_i32)),
            "the source finished after {calls} handler calls with the value {value:?}"
        );
        if timer {
            let key = Key::from(KEY);
            let mut rows = pin!(self.timers.get_key_times(TimerType::Application, &key));
            ensure!(rows.next().await.is_none(), "the timer kept its row");
        }
        Ok(())
    }

    async fn value(&self) -> Result<Option<Value>> {
        committed_json_value(&self.raw, self.collection.id().state_key().clone(), COUNT).await
    }
}

/// The delivery of the message from offset 0.
async fn message(source: &OffsetTracker) -> Result<Event> {
    let script = Script::one_key(&[Step::Count], 1);
    let ([mut queue, ..], _ids) = events(&script, source).await?;
    queue.pop_front().ok_or_eyre("the script has no message")
}
