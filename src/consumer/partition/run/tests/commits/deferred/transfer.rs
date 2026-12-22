//! The manager or the queue can hold the successor at the time of transfer.

use super::super::super::registry;
use super::super::terminal;
use super::*;
use crate::consumer::message::ConsumerMessage;
use crate::consumer::middleware::tests::test_support::TestError;
use crate::consumer::middleware::{FallibleHandler, LeafHandler};
use crate::consumer::{DemandType, EventContext, Uncommitted};
use crate::error::ErrorCategory;
use crate::state::manager::test_manager;
use crate::state::session::MarkerAccessExt;
use crate::timers::store::Slab;
use crate::timers::store::operations::TriggerOperations;
use parking_lot::Mutex;
use std::future::ready;

#[derive(Clone, Copy)]
enum Scenario {
    Queue,
    Manager { first: First, cancel: bool },
    Cancelled { first: First, clear: bool },
}

#[derive(Clone, Copy)]
enum First {
    Application,
    Retry,
}

/// Schedule the successor only on the first call for the original tag.
#[derive(Clone)]
struct RescheduleOnce {
    original: TimerEventRef,
    scenario: Scenario,
    segment: Uuid,
    calls: Arc<Mutex<Vec<TimerEventRef>>>,
}

impl FallibleHandler for RescheduleOnce {
    type Error = TestError;
    type Output = ();
    type Payload = Value;

    async fn on_timer<C: EventContext<Payload = Value>>(
        &self,
        context: C,
        trigger: Trigger,
        _: DemandType,
    ) -> Result<(), TestError> {
        let event = identity(&trigger);
        assert_eq!(
            context.marker_identity().map_err(terminal)?.send_source(),
            timer_source(self.segment, KEY, event),
            "the send source differs from the delivered timer"
        );
        let first = {
            let mut calls = self.calls.lock();
            let first = !calls.contains(&event);
            calls.push(event);
            first
        };
        if matches!(self.scenario, Scenario::Cancelled { .. }) {
            let times = context
                .scheduled(TimerType::Application)
                .await
                .map_err(terminal)?;
            assert!(times.is_empty(), "the retry restored a cancelled successor");
            return Ok(());
        }
        if first && event == self.original {
            context
                .schedule(trigger.time, TimerType::Application)
                .await
                .map_err(terminal)?;
            context.commit().await.map_err(terminal)?;
            if !matches!(self.scenario, Scenario::Queue) {
                return Err(TestError(ErrorCategory::Transient));
            }
        } else if event == self.original && !matches!(self.scenario, Scenario::Queue) {
            assert_eq!(
                context
                    .scheduled(TimerType::Application)
                    .await
                    .map_err(terminal)?,
                [trigger.time],
                "the retry lost the committed schedule"
            );
            context
                .schedule(trigger.time, TimerType::Application)
                .await
                .map_err(terminal)?;
            context.commit().await.map_err(terminal)?;
            if matches!(self.scenario, Scenario::Manager { cancel: true, .. }) {
                context
                    .unschedule(trigger.time, TimerType::Application)
                    .await
                    .map_err(terminal)?;
            }
        }
        Ok(())
    }

    fn on_message<C: EventContext<Payload = Value>>(
        &self,
        _: C,
        _: ConsumerMessage<Value>,
        _: DemandType,
    ) -> impl Future<Output = Result<(), TestError>> {
        ready(Err(terminal(())))
    }

    fn on_excise<C: EventContext<Payload = Value>>(
        &self,
        _: C,
        _: ConsumerMessage<()>,
        _: DemandType,
    ) -> impl Future<Output = Result<(), TestError>> {
        ready(Err(terminal(())))
    }

    async fn shutdown(self) {}
}

#[test]
fn a_stale_manager_copy_cannot_erase_a_committed_successor() -> Result<()> {
    transfer(Scenario::Queue)
}

#[test]
fn a_manager_successor_survives_deferral_unless_the_retry_cancels_it() -> Result<()> {
    transfer(Scenario::Manager {
        first: First::Application,
        cancel: false,
    })?;
    transfer(Scenario::Manager {
        first: First::Application,
        cancel: true,
    })
}

#[test]
fn a_retry_preserves_a_pending_manager_successor() -> Result<()> {
    transfer(Scenario::Manager {
        first: First::Retry,
        cancel: false,
    })
}

#[test]
fn a_retry_can_cancel_a_pending_manager_successor() -> Result<()> {
    transfer(Scenario::Manager {
        first: First::Retry,
        cancel: true,
    })
}

#[test]
fn a_transfer_cannot_restore_a_cancelled_manager_successor() -> Result<()> {
    for clear in [false, true] {
        for first in [First::Application, First::Retry] {
            transfer(Scenario::Cancelled { first, clear })?;
        }
    }
    Ok(())
}

fn seed(order: Scenario) -> Result<Fixture> {
    let mut fixture = paused(Fixture::new(TimerType::DeferredTimer))?;
    fixture.wakeup.time = fixture
        .original
        .time
        .add_duration(fixture.store.slab_size())?;
    paused(async {
        let (stream, shared, _shutdown) = fixture.start().await?;
        let timers = &shared.timers;
        let timer = &fixture.original;
        timers.schedule_trigger(timer.clone()).await?;
        if !matches!(order, Scenario::Queue) {
            fixture.queue.delete_key(&timer.key).await?;
        }
        if let Scenario::Cancelled { clear, .. } = order {
            let original = timeout(GUARD, pin!(stream).next())
                .await?
                .ok_or_eyre("missing original")?
                .fire()
                .await
                .ok_or_eyre("original did not fire")?;
            // Apply the two manager writes of separate commits.
            timers
                .schedule_trigger(Trigger::for_testing(
                    timer.key.clone(),
                    timer.time,
                    timer.timer_type,
                ))
                .await?;
            let next = timers
                .current_timer_tag(&timer.key, timer.time, timer.timer_type)
                .await?;
            ensure!(
                next.is_some_and(|tag| tag != timer.tag),
                "missing successor"
            );
            if clear {
                timers.unschedule_all(&timer.key, timer.timer_type).await?;
            } else {
                timers
                    .unschedule(&timer.key, timer.time, timer.timer_type)
                    .await?;
            }

            // Stop after deferral and before the source commits.
            timers.schedule_trigger(fixture.wakeup.clone()).await?;
            fixture.queue.defer_first_timer(original.trigger()).await?;
            original.abort().await;
        } else if matches!(order, Scenario::Queue) {
            timers.schedule_trigger(fixture.wakeup.clone()).await?;
        }
        Ok(())
    })?;
    Ok(fixture)
}

fn transfer(order: Scenario) -> Result<()> {
    let fixture = seed(order)?;
    dispatch_transfer(order, &fixture)
}

#[test]
fn a_retry_retires_the_slab_after_an_interrupted_transfer() -> Result<()> {
    let fixture = seed(Scenario::Queue)?;
    let timer = &fixture.original;
    // A legacy transfer could leave only the slab entry.
    paused(async {
        fixture
            .store
            .operations()
            .delete_key_trigger(timer.timer_type, &timer.key, timer.time)
            .await?;
        Ok(())
    })?;
    dispatch_transfer(Scenario::Queue, &fixture)
}

#[test]
fn a_retry_retires_the_key_after_an_interrupted_transfer() -> Result<()> {
    let fixture = paused(Fixture::new(TimerType::DeferredTimer))?;
    let timer = &fixture.original;
    paused(async {
        fixture.store.add_trigger(timer.clone()).await?;
        let slab = Slab::from_time(fixture.store.slab_size(), timer.time);
        fixture
            .store
            .operations()
            .delete_slab_trigger(&slab, timer.timer_type, &timer.key, timer.time)
            .await?;
        Ok(())
    })?;
    fixture.reload(false, Traffic::Empty)?;
    paused(async {
        let (_stream, shared, _shutdown) = fixture.start().await?;
        let listed = shared
            .timers
            .scheduled_times(&timer.key, timer.timer_type)
            .await?;
        ensure!(
            listed.is_empty(),
            "the transfer left a key without a wakeup"
        );
        Ok(())
    })
}

fn dispatch_transfer(order: Scenario, fixture: &Fixture) -> Result<()> {
    paused(async {
        let (stream, shared, _shutdown) = fixture.start().await?;
        let mut stream = pin!(stream);
        let original = identity(&fixture.original);
        let segment = fixture.store.segment_id();
        let owner = test_manager(
            fixture.raw.clone(),
            fixture.dedup.clone(),
            registry()?,
            segment,
            (),
            MemoryLoader::<Value>::new(),
        );
        let calls = Arc::new(Mutex::new(Vec::with_capacity(3)));
        let leaf = RescheduleOnce {
            original,
            scenario: order,
            segment,
            calls: Arc::clone(&calls),
        };
        let handler = retry(timer_handler(&shared, LeafHandler::new(leaf))?)?;
        let run = async |event| -> Result<()> {
            let crashed = dispatch(
                UncommittedEvent::Timer(event),
                &handler,
                &shared,
                &owner,
                &fixture.tally,
            )
            .await?;
            ensure!(
                !crashed && !shared.stop.is_set(),
                "the timer stopped before settlement"
            );
            Ok(())
        };
        let key = &fixture.original.key;
        if matches!(order, Scenario::Manager { .. }) {
            // The application schedules at its own time, commits and fails.
            let first = timeout(GUARD, stream.next())
                .await?
                .ok_or_eyre("missing original")?;
            ensure!(identity(first.trigger()) == original, "wrong original");
            run(first).await?;
        }

        let [reload, application] = pair(stream.as_mut()).await?;
        let managed = identity(application.trigger());
        let successor = match order {
            Scenario::Queue => {
                ensure!(
                    identity(reload.trigger()) == identity(&fixture.wakeup) && managed == original,
                    "wrong stale timer"
                );
                run(reload).await?;
                check_retired(application, &shared).await?;
                queued(fixture).await?
            }
            Scenario::Manager { first, .. } | Scenario::Cancelled { first, .. } => {
                ensure!(
                    queued(fixture).await? == original,
                    "the queue lost the original"
                );
                match first {
                    First::Application => {
                        run(application).await?;
                        run(reload).await?;
                    }
                    First::Retry => {
                        run(reload).await?;
                        check_retired(application, &shared).await?;
                    }
                }
                managed
            }
        };
        if !matches!(order, Scenario::Cancelled { .. }) {
            ensure!(
                successor.time == original.time && successor.tag != original.tag,
                "the two owners did not hold distinct deliveries"
            );
        }
        if matches!(
            order,
            Scenario::Queue | Scenario::Manager { cancel: false, .. }
        ) {
            run(fixture.fired(stream.as_mut()).await?).await?;
        }

        check_calls(order, &calls.lock(), original, successor)?;
        ensure!(
            fixture.queue.deferred_times(key).await?.is_empty()
                && fixture.store.retry_slot(key).await?.is_none(),
            "the retry did not drain the queue"
        );
        Ok(())
    })
}

async fn check_retired(application: PendingTimer<Adapter>, shared: &Shared) -> Result<()> {
    let trigger = application.trigger();
    ensure!(
        shared
            .timers
            .current_timer_tag(&trigger.key, trigger.time, trigger.timer_type)
            .await?
            .is_none(),
        "the retry left the pending delivery in the manager"
    );
    ensure!(
        application.fire().await.is_none(),
        "the transferred timer could still fire from the manager"
    );
    Ok(())
}

async fn queued(fixture: &Fixture) -> Result<TimerEventRef> {
    let row = fixture
        .queue
        .get_next_deferred_timer(&fixture.original.key)
        .await?
        .ok_or_eyre("missing queued delivery")?;
    ensure!(row.next.is_none(), "the queue already held both deliveries");
    Ok(identity(&row.trigger))
}

/// Return the retry first regardless of the order in the scheduler.
async fn pair<S: Stream<Item = PendingTimer<Adapter>> + Unpin>(
    mut stream: S,
) -> Result<[PendingTimer<Adapter>; 2]> {
    let mut pending = [
        timeout(GUARD, stream.next())
            .await?
            .ok_or_eyre("missing first timer")?,
        timeout(GUARD, stream.next())
            .await?
            .ok_or_eyre("missing second timer")?,
    ];
    if pending[0].timer_type() == TimerType::Application {
        pending.swap(0, 1);
    }
    ensure!(
        pending[0].timer_type() == TimerType::DeferredTimer
            && pending[1].timer_type() == TimerType::Application,
        "expected a retry and an application timer"
    );
    Ok(pending)
}

fn check_calls(
    order: Scenario,
    calls: &[TimerEventRef],
    original: TimerEventRef,
    successor: TimerEventRef,
) -> Result<()> {
    match order {
        Scenario::Cancelled { .. } => ensure!(
            calls == [original] && successor == original,
            "the transfer restored a cancelled successor {calls:?}"
        ),
        Scenario::Queue => ensure!(
            calls == [original, successor],
            "unexpected deliveries {calls:?}"
        ),
        Scenario::Manager { cancel: false, .. } => ensure!(
            calls == [original, original, successor],
            "the retry lost the successor {calls:?}"
        ),
        Scenario::Manager { cancel: true, .. } => ensure!(
            calls == [original, original],
            "the retry did not cancel the successor {calls:?}"
        ),
    }

    Ok(())
}
